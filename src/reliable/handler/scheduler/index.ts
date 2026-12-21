import type { HandlerContext } from '../../../channel/context/index.ts'
import type { RuntimeTimeout } from '../../../runtime/types/index.ts'
import { type DisconnectReason, PeerDisconnected } from '../../message/index.ts'
import type { ReliablePeer } from '../../peer/index.ts'
import type { PeerRegistry } from '../../registry/index.ts'
import type { HandlerSettings } from '../settings/index.ts'
import type { PacketTransport } from '../transport/index.ts'

/**
 * Tick timer, resting wheel, dirty microtask flush and delayed acks for peers
 * @class
 */
export class PeerScheduler {
  /**
   * Milliseconds each slot of resting peers covers
   */
  private static readonly restStep: number = 50

  /**
   * Bound wake callback passed to each ReliablePeer
   */
  public readonly wake: (peer: ReliablePeer) => void

  /**
   * Handler settings for timers and timeouts
   */
  private readonly settings: HandlerSettings

  /**
   * Active peer registry
   */
  private readonly registry: PeerRegistry

  /**
   * Outbound packet writer
   */
  private readonly transport: PacketTransport

  /**
   * Callback invoked if a connecting client peer times out
   */
  private readonly onConnectingTimeout: () => void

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
   * Peers every tick looks at
   */
  private readonly awake: Set<ReliablePeer>

  /**
   * Quiet peers by the slot they wake in
   */
  private readonly resting: Map<number, Set<ReliablePeer>>

  /**
   * Last slot whose peers were woken
   */
  private wokenTo: number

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
   * Tick timer, or null
   */
  private timer: RuntimeTimeout | null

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
   * @param registry active peer registry
   * @param transport outbound packet writer
   * @param onConnectingTimeout rejects pending client connect promise on timeout
   */
  public constructor(
    settings: HandlerSettings,
    registry: PeerRegistry,
    transport: PacketTransport,
    onConnectingTimeout: () => void,
  ) {
    this.settings = settings
    this.registry = registry
    this.transport = transport
    this.onConnectingTimeout = onConnectingTimeout
    this.dirty = new Set<ReliablePeer>()
    this.flushing = new Set<ReliablePeer>()
    this.acking = new Set<ReliablePeer>()
    this.awake = new Set<ReliablePeer>()
    this.resting = new Map<number, Set<ReliablePeer>>()
    this.wokenTo = 0
    this.backed = false
    this.gone = []
    this.goneReasons = []
    this.context = null
    this.timer = null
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
   * Starts the tick timer if not already running, returning whether it started
   * @param context pipeline slot to reply from
   * @param tickClient per-tick client handshake maintenance callback
   */
  public start(
    context: HandlerContext,
    tickClient: (context: HandlerContext, now: number) => boolean,
  ): boolean {
    if (this.timer !== null) return false

    this.wokenTo = Math.floor(performance.now() / PeerScheduler.restStep)
    this.timer = setInterval((): void => {
      this.update(context, tickClient)
    }, this.settings.tick)
    this.timer.unref()
    return true
  }

  /**
   * Clears timers and all scheduling sets
   */
  public stop(): void {
    if (this.timer !== null) clearInterval(this.timer)
    if (this.ackTimer !== null) clearTimeout(this.ackTimer)
    this.timer = null
    this.ackTimer = null
    this.gone.length = 0
    this.goneReasons.length = 0
    for (const peer of this.dirty) peer.dirty = false
    this.dirty.clear()
    for (const peer of this.flushing) peer.dirty = false
    this.flushing.clear()
    this.acking.clear()
    this.awake.clear()
    this.resting.clear()
  }

  /**
   * Adds a newly created or admitted peer to the active tick set
   * @param peer peer to track on every tick
   */
  public addAwake(peer: ReliablePeer): void {
    this.awake.add(peer)
  }

  /**
   * Removes a peer from every scheduler set
   * @param peer peer leaving the handler
   */
  public detach(peer: ReliablePeer): void {
    this.rouse(peer)
    this.awake.delete(peer)
    peer.dirty = false
    this.dirty.delete(peer)
    this.acking.delete(peer)
  }

  /**
   * Notes a peer as having something to send and flushes on the next microtask
   * @param peer the peer
   */
  public schedule(peer: ReliablePeer): void {
    if (peer.restingIn >= 0) this.rouse(peer)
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
    this.drop(context, peer, 'local')
  }

  /**
   * Forgets a peer and tells the pipeline
   * @param context pipeline slot to reply from
   * @param peer the peer to drop
   * @param reason why
   */
  public drop(
    context: HandlerContext,
    peer: ReliablePeer,
    reason: DisconnectReason,
  ): void {
    const wasConnecting = peer.state === 'connecting'
    peer.state = 'closed'
    this.registry.remove(peer)
    this.detach(peer)
    if (wasConnecting) {
      this.onConnectingTimeout()
      return
    }

    context.fireUserEventTriggered(new PeerDisconnected(peer, reason))
  }

  /**
   * Whether a peer is still connected after a send pass
   * @param peer the peer
   */
  public static isConnected(peer: ReliablePeer): boolean {
    return peer.state === 'connected'
  }

  /**
   * Puts a resting peer back among the ones every tick looks at
   * @param peer the peer
   */
  private rouse(peer: ReliablePeer): void {
    const slot = peer.restingIn
    if (slot < 0) return

    const resting = this.resting.get(slot)
    resting?.delete(peer)
    if (resting?.size === 0) this.resting.delete(slot)
    peer.restingIn = -1
    this.awake.add(peer)
  }

  /**
   * Takes a quiet peer out of the tick
   * @param peer the peer
   * @param now current time in ms
   */
  private rest(peer: ReliablePeer, now: number): void {
    const step = PeerScheduler.restStep
    const until = Math.min(
      peer.quietUntil,
      peer.lastReceivedAt + this.settings.timeout,
    )
    if (until - now < step * 2) return

    const slot = Math.floor(until / step)
    const resting = this.resting.get(slot)
    if (resting === undefined) {
      this.resting.set(slot, new Set<ReliablePeer>([peer]))
    } else {
      resting.add(peer)
    }

    peer.restingIn = slot
    this.awake.delete(peer)
  }

  /**
   * Wakes the resting peers whose slot has come
   * @param now current time in ms
   */
  private wakeDue(now: number): void {
    const slot = Math.floor(now / PeerScheduler.restStep)
    if (this.resting.size === 0) {
      this.wokenTo = slot
      return
    }

    for (let due = this.wokenTo + 1; due <= slot; due++) {
      const resting = this.resting.get(due)
      if (resting === undefined) continue

      this.resting.delete(due)
      for (const peer of resting) {
        peer.restingIn = -1
        this.awake.add(peer)
      }
    }

    this.wokenTo = slot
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
      if (this.backed) this.rouse(peer)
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

  /**
   * One tick, handles timeouts, resends, acks and keep-alives for every peer
   * @param context pipeline slot to reply from
   * @param tickClient per-tick client handshake maintenance callback
   */
  private update(
    context: HandlerContext,
    tickClient: (context: HandlerContext, now: number) => boolean,
  ): void {
    const now = performance.now()
    if (tickClient(context, now)) return

    const settings = this.settings
    this.backed = this.transport.isBacked(context)
    this.wakeDue(now)

    let wrote = false
    const gone = this.gone
    const reasons = this.goneReasons
    for (const peer of this.awake) {
      if (peer.state !== 'connected') continue
      if (now - peer.lastReceivedAt > settings.timeout) {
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
      if (PeerScheduler.isConnected(peer)) this.rest(peer, now)
    }

    if (wrote) context.flush()

    if (gone.length > 0) {
      try {
        for (let index = 0; index < gone.length; index++) {
          const peer = gone[index]
          const reason = reasons[index]
          if (peer !== undefined && reason !== undefined) {
            this.drop(context, peer, reason)
          }
        }
      } finally {
        gone.length = 0
        reasons.length = 0
      }
    }
  }
}
