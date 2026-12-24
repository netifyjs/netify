import type { HandlerContext } from '../../../channel/context/index.ts'
import type { RuntimeTimeout } from '../../../runtime/types/index.ts'
import type { DisconnectReason } from '../../message/index.ts'
import type { PeerEngine } from '../../peer/index.ts'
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
  public readonly wake: (engine: PeerEngine) => void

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
  private dirty: Set<PeerEngine>

  /**
   * Spare set swapped with dirty during flushDirty
   */
  private flushing: Set<PeerEngine>

  /**
   * Peers owed a lone ack
   */
  private readonly acking: Set<PeerEngine>

  /**
   * Whether the socket still holds too much from earlier sends
   */
  private backed: boolean

  /**
   * Reused peer list collected for disconnection during update
   */
  private readonly gone: PeerEngine[]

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
    this.dirty = new Set<PeerEngine>()
    this.flushing = new Set<PeerEngine>()
    this.acking = new Set<PeerEngine>()
    this.backed = false
    this.gone = []
    this.goneReasons = []
    this.context = null
    this.ackTimer = null
    this.scheduled = false
    this.wake = (engine: PeerEngine): void => {
      this.schedule(engine)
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
    for (const engine of this.dirty) engine.dirty = false
    this.dirty.clear()
    for (const engine of this.flushing) engine.dirty = false
    this.flushing.clear()
    this.acking.clear()
  }

  /**
   * Notes a peer as having something to send and flushes on the next microtask
   * @param engine the peer
   */
  public schedule(engine: PeerEngine): void {
    if (engine.restingIn >= 0) this.wheel.rouse(engine)
    if (engine.dirty) return

    engine.dirty = true
    this.dirty.add(engine)
    if (this.scheduled) return

    this.scheduled = true
    queueMicrotask(this.flushTask)
  }

  /**
   * Holds a lone ack back briefly in case something can ride along with it
   * @param engine the peer owed an ack
   */
  public delayAck(engine: PeerEngine): void {
    this.acking.add(engine)
    if (this.ackTimer !== null) return

    this.ackTimer = setTimeout(this.ackFlushTask, this.settings.ackDelay)
  }

  /**
   * Packs a peer's packets and writes them
   * @param context pipeline slot to reply from
   * @param engine the peer
   * @param now current time in ms
   * @param force send a lone ack if one is owed
   */
  public send(
    context: HandlerContext,
    engine: PeerEngine,
    now: number,
    force: boolean,
  ): boolean {
    if (this.backed) return false

    try {
      return this.transport.sendPeer(context, engine, now, force)
    } catch (error) {
      this.fail(context, engine, error)
      return false
    }
  }

  /**
   * Sends everything a peer has once and says goodbye
   * @param context pipeline slot to reply from
   * @param engine the peer hanging up
   * @param now current time in ms
   */
  public hangUp(
    context: HandlerContext,
    engine: PeerEngine,
    now: number,
  ): void {
    this.backed = false
    this.send(context, engine, now, true)
    if (PeerScheduler.isConnected(engine)) {
      this.transport.sendDisconnect(context, engine)
    }
  }

  /**
   * Reports what went wrong with a peer and drops it
   * @param context pipeline slot to reply from
   * @param engine the peer to drop
   * @param error what went wrong
   */
  public fail(
    context: HandlerContext,
    engine: PeerEngine,
    error: unknown,
  ): void {
    context.fireExceptionCaught(error)
    if (!PeerScheduler.isConnected(engine)) return

    this.transport.sendDisconnect(context, engine)
    context.flush()
    this.lifecycle.drop(context, engine, 'local')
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
    for (const engine of this.wheel.awake) {
      if (engine.state !== 'connected') continue
      if (now - engine.lastReceivedAt > timeout) {
        gone.push(engine)
        reasons.push('timeout')
        continue
      }

      const reason = this.backed ? null : engine.ending(now)
      if (reason !== null) {
        this.hangUp(context, engine, now)
        wrote = true
        if (!PeerScheduler.isConnected(engine)) continue

        gone.push(engine)
        reasons.push(reason)
        continue
      }

      if (engine.isDue(now) && this.send(context, engine, now, true))
        wrote = true
      if (PeerScheduler.isConnected(engine)) {
        this.wheel.rest(
          engine,
          Math.min(engine.quietUntil, engine.lastReceivedAt + timeout),
          now,
        )
      }
    }

    if (wrote) context.flush()

    if (gone.length > 0) {
      try {
        for (let index = 0; index < gone.length; index++) {
          const engine = gone[index]
          const reason = reasons[index]
          if (engine !== undefined && reason !== undefined) {
            this.lifecycle.drop(context, engine, reason)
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
   * @param engine the peer
   */
  public static isConnected(engine: PeerEngine): boolean {
    return engine.state === 'connected'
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
    for (const engine of this.acking) {
      if (this.backed) this.wheel.rouse(engine)
      if (engine.state === 'connected' && engine.owesAck) {
        if (this.send(context, engine, now, true)) wrote = true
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
    for (const engine of dirty) {
      engine.dirty = false
      if (engine.state !== 'connected') continue
      if (this.send(context, engine, now, false)) wrote = true
      if (PeerScheduler.isConnected(engine) && engine.owesAck) {
        this.delayAck(engine)
      }
    }

    dirty.clear()
    if (wrote) context.flush()
  }
}
