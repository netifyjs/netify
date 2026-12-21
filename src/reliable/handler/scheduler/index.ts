import type { HandlerContext } from '../../../channel/context/index.ts'
import type { RuntimeTimeout } from '../../../runtime/types/index.ts'
import type { DisconnectReason } from '../../message/index.ts'
import type { ReliablePeer } from '../../peer/index.ts'
import type { PeerLifecycle } from '../lifecycle/index.ts'
import type { HandlerSettings } from '../settings/index.ts'
import type { PacketTransport } from '../transport/index.ts'
import type { RestingWheel } from '../wheel/index.ts'

/**
 * Decides when each peer's packets go out
 * @class
 */
export class PeerScheduler {
  /**
   * Bound wake callback passed to each ReliablePeer
   */
  public readonly wake: (peer: ReliablePeer) => void

  /**
   * Handler settings for timers and timeouts
   */
  private readonly settings: HandlerSettings

  /**
   * Peers by when they next need looking at
   */
  private readonly wheel: RestingWheel

  /**
   * Lets peers go
   */
  private readonly lifecycle: PeerLifecycle

  /**
   * Outbound packet writer
   */
  private readonly transport: PacketTransport

  /**
   * Peers with something new to send
   */
  private dirty: Set<ReliablePeer>

  /**
   * Spare set swapped with dirty during flushDirty
   */
  private flushing: Set<ReliablePeer>

  /**
   * Peers owed a lone ack
   */
  private readonly acking: Set<ReliablePeer>

  /**
   * Whether the socket still holds too much from earlier sends
   */
  private backed: boolean

  /**
   * Reused peer list collected for disconnection during update
   */
  private readonly gone: ReliablePeer[]

  /**
   * Reused disconnect reasons lined up with gone
   */
  private readonly goneReasons: DisconnectReason[]

  /**
   * Pipeline slot for scheduled microtasks and timers, or null
   */
  private context: HandlerContext | null

  /**
   * Delayed ack timer, or null
   */
  private ackTimer: RuntimeTimeout | null

  /**
   * Whether a flush is already on its way
   */
  private scheduled: boolean

  /**
   * Runs the microtask flush for dirty peers
   */
  private readonly flushTask: () => void

  /**
   * Runs the delayed ack timer callback
   */
  private readonly ackFlushTask: () => void

  /**
   * Fresh peer scheduling state
   * @param settings resolved handler settings
   * @param wheel peers by when they next need looking at
   * @param lifecycle lets peers go
   * @param transport outbound packet writer
   */
  public constructor(
    settings: HandlerSettings,
    wheel: RestingWheel,
    lifecycle: PeerLifecycle,
    transport: PacketTransport,
  ) {
    this.settings = settings
    this.wheel = wheel
    this.lifecycle = lifecycle
    this.transport = transport
    this.dirty = new Set<ReliablePeer>()
    this.flushing = new Set<ReliablePeer>()
    this.acking = new Set<ReliablePeer>()
    this.backed = false
    this.gone = []
    this.goneReasons = []
    this.context = null
    this.ackTimer = null
    this.scheduled = false
    this.wake = (peer: ReliablePeer): void => {
      this.schedule(peer)
    }
    this.flushTask = (): void => {
      const context = this.context
      if (context !== null) this.flushDirty(context)
    }
    this.ackFlushTask = (): void => {
      this.ackTimer = null
      const context = this.context
      if (context !== null) this.flushAcks(context)
    }
  }

  /**
   * Stores the active pipeline context for microtask and timer flushes
   * @param context pipeline slot to reply from
   */
  public setContext(context: HandlerContext): void {
    this.context = context
  }

  /**
   * Clears the ack timer and everything queued
   */
  public stop(): void {
    if (this.ackTimer !== null) clearTimeout(this.ackTimer)
    this.ackTimer = null
    this.gone.length = 0
    this.goneReasons.length = 0
    for (const peer of this.dirty) peer.dirty = false
    this.dirty.clear()
    for (const peer of this.flushing) peer.dirty = false
    this.flushing.clear()
    this.acking.clear()
  }

  /**
   * Notes a peer as having something to send and flushes on the next microtask
   * @param peer the peer
   */
  public schedule(peer: ReliablePeer): void {
    if (peer.restingIn >= 0) this.wheel.rouse(peer)
    if (peer.dirty) return

    peer.dirty = true
    this.dirty.add(peer)
    if (this.scheduled) return

    this.scheduled = true
    queueMicrotask(this.flushTask)
  }

  /**
   * Holds a lone ack back briefly in case something can ride along with it
   * @param peer the peer owed an ack
   */
  public delayAck(peer: ReliablePeer): void {
    this.acking.add(peer)
    if (this.ackTimer !== null) return

    this.ackTimer = setTimeout(this.ackFlushTask, this.settings.ackDelay)
  }

  /**
   * Packs a peer's packets and writes them
   * @param context pipeline slot to reply from
   * @param peer the peer
   * @param now current time in ms
   * @param force send a lone ack if one is owed
   */
  public send(
    context: HandlerContext,
    peer: ReliablePeer,
    now: number,
    force: boolean,
  ): boolean {
    if (this.backed) return false

    try {
      return this.transport.sendPeer(context, peer, now, force)
    } catch (error) {
      this.fail(context, peer, error)
      return false
    }
  }

  /**
   * Sends everything a peer has once and says goodbye
   * @param context pipeline slot to reply from
   * @param peer the peer hanging up
   * @param now current time in ms
   */
  public hangUp(
    context: HandlerContext,
    peer: ReliablePeer,
    now: number,
  ): void {
    this.backed = false
    this.send(context, peer, now, true)
    if (PeerScheduler.isConnected(peer)) {
      this.transport.sendDisconnect(context, peer)
    }
  }

  /**
   * Reports what went wrong with a peer and drops it
   * @param context pipeline slot to reply from
   * @param peer the peer to drop
   * @param error what went wrong
   */
  public fail(
    context: HandlerContext,
    peer: ReliablePeer,
    error: unknown,
  ): void {
    context.fireExceptionCaught(error)
    if (!PeerScheduler.isConnected(peer)) return

    this.transport.sendDisconnect(context, peer)
    context.flush()
    this.lifecycle.drop(context, peer, 'local')
  }

  /**
   * One tick, handles timeouts, resends, acks and keep-alives for every peer
   * @param context pipeline slot to reply from
   * @param now current time in ms
   */
  public update(context: HandlerContext, now: number): void {
    const timeout = this.settings.timeout
    this.backed = this.transport.isBacked(context)
    this.wheel.turn(now)

    let wrote = false
    const gone = this.gone
    const reasons = this.goneReasons
    for (const peer of this.wheel.awake) {
      if (peer.state !== 'connected') continue
      if (now - peer.lastReceivedAt > timeout) {
        gone.push(peer)
        reasons.push('timeout')
        continue
      }

      const reason = this.backed ? null : peer.ending(now)
      if (reason !== null) {
        this.hangUp(context, peer, now)
        wrote = true
        if (!PeerScheduler.isConnected(peer)) continue

        gone.push(peer)
        reasons.push(reason)
        continue
      }

      if (peer.isDue(now) && this.send(context, peer, now, true)) wrote = true
      if (PeerScheduler.isConnected(peer)) {
        this.wheel.rest(
          peer,
          Math.min(peer.quietUntil, peer.lastReceivedAt + timeout),
          now,
        )
      }
    }

    if (wrote) context.flush()

    if (gone.length > 0) {
      try {
        for (let index = 0; index < gone.length; index++) {
          const peer = gone[index]
          const reason = reasons[index]
          if (peer !== undefined && reason !== undefined) {
            this.lifecycle.drop(context, peer, reason)
          }
        }
      } finally {
        gone.length = 0
        reasons.length = 0
      }
    }
  }

  /**
   * Whether a peer is still connected after a send pass
   * @param peer the peer
   */
  public static isConnected(peer: ReliablePeer): boolean {
    return peer.state === 'connected'
  }

  /**
   * Sends the acks that waited
   * @param context pipeline slot to reply from
   */
  private flushAcks(context: HandlerContext): void {
    if (this.acking.size === 0) return

    const now = performance.now()
    this.backed = this.transport.isBacked(context)

    let wrote = false
    for (const peer of this.acking) {
      if (this.backed) this.wheel.rouse(peer)
      if (peer.state === 'connected' && peer.owesAck) {
        if (this.send(context, peer, now, true)) wrote = true
      }
    }

    this.acking.clear()
    if (wrote) context.flush()
  }

  /**
   * Sends whatever the dirty peers have queued
   * @param context pipeline slot to reply from
   */
  private flushDirty(context: HandlerContext): void {
    this.scheduled = false
    const dirty = this.dirty
    if (dirty.size === 0) return

    const now = performance.now()
    this.backed = this.transport.isBacked(context)
    this.dirty = this.flushing
    this.flushing = dirty

    let wrote = false
    for (const peer of dirty) {
      peer.dirty = false
      if (peer.state !== 'connected') continue
      if (this.send(context, peer, now, false)) wrote = true
      if (PeerScheduler.isConnected(peer) && peer.owesAck) {
        this.delayAck(peer)
      }
    }

    dirty.clear()
    if (wrote) context.flush()
  }
}
