import { ByteBuf } from '../../buffer/index.ts'
import type { Channel } from '../../channel/index.ts'
import type { HandlerContext } from '../../channel/context/index.ts'
import { DuplexHandlerAdapter } from '../../channel/handler/duplex/index.ts'
import { DatagramPacket } from '../../datagram/packet/index.ts'
import { WebSocketFrame } from '../../codec/websocket/frame/base/index.ts'

/**
 * Limits for a traffic shaping handler, 0 turns one off
 */
export type TrafficShapingOptions = {
  /**
   * Bytes read per second
   */
  readonly readLimit?: number

  /**
   * Bytes written per second
   */
  readonly writeLimit?: number

  /**
   * Longest a single read or write waits in milliseconds, 15000 by default
   */
  readonly maxDelay?: number
}

/**
 * A write waiting for its turn
 */
type Held = {
  /**
   * What to send
   */
  readonly message: unknown

  /**
   * Release time from performance.now()
   */
  readonly due: number

  /**
   * Settles the caller's promise
   */
  readonly result: PromiseWithResolvers<undefined>
}

/**
 * One channel's state
 */
type Lane = {
  /**
   * Where held reads and writes carry on
   */
  readonly context: HandlerContext

  /**
   * Writes waiting, oldest first
   */
  readonly held: Held[]

  /**
   * Bytes read as of the last message
   */
  seen: number

  /**
   * Timer for the oldest held write, or null
   */
  timer: Timer | null

  /**
   * A flush is owed
   */
  flush: boolean

  /**
   * Ends a read delay early, or null
   */
  wake: (() => void) | null
}

/**
 * Spends bytes against a rate and says how long to wait
 * @class
 */
export class TokenBucket {
  /**
   * Bytes per second, 0 for no limit
   */
  public readonly limit: number

  /**
   * Bytes that can go now, negative when in debt
   */
  private tokens: number

  /**
   * When tokens were last topped up
   */
  private at: number

  /**
   * Starts full
   * @param limit bytes per second
   */
  public constructor(limit: number) {
    if (!Number.isFinite(limit) || limit < 0) {
      throw new RangeError('Limit is invalid')
    }

    this.limit = limit
    this.tokens = limit
    this.at = performance.now()
  }

  /**
   * Spends bytes and returns how many milliseconds to wait first
   * @param bytes the size
   */
  public take(bytes: number): number {
    if (this.limit === 0 || bytes <= 0) return 0

    const now = performance.now()
    this.tokens = Math.min(
      this.limit,
      this.tokens + ((now - this.at) * this.limit) / 1000,
    )
    this.at = now
    this.tokens -= bytes

    return this.tokens >= 0 ? 0 : (-this.tokens * 1000) / this.limit
  }
}

/**
 * Slows reads and writes down to a byte rate instead of dropping them
 * @class
 */
export class TrafficShapingHandler extends DuplexHandlerAdapter {
  /**
   * Read delay check interval in ms
   */
  private static readonly poll: number = 100

  /**
   * The read bucket
   */
  private readonly reads: TokenBucket

  /**
   * The write bucket
   */
  private readonly writes: TokenBucket

  /**
   * Longest wait in milliseconds
   */
  private readonly maxDelay: number

  /**
   * State for each channel
   */
  private readonly lanes: Map<Channel, Lane>

  /**
   * Writes held across every channel
   */
  private waiting: number

  /**
   * Sets the limits
   * @param options the limits
   */
  public constructor(options: TrafficShapingOptions) {
    super()

    const maxDelay = options.maxDelay ?? 15000
    if (!Number.isFinite(maxDelay) || maxDelay < 0) {
      throw new RangeError('Delay is invalid')
    }

    this.reads = new TokenBucket(options.readLimit ?? 0)
    this.writes = new TokenBucket(options.writeLimit ?? 0)
    this.maxDelay = maxDelay
    this.lanes = new Map<Channel, Lane>()
    this.waiting = 0
  }

  /**
   * Size of a message as it goes out
   * @param message the message
   */
  public static sizeOf(message: unknown): number {
    if (message instanceof ByteBuf) return message.readableBytes
    if (message instanceof Uint8Array) return message.length
    if (typeof message === 'string') return Buffer.byteLength(message)
    if (message instanceof DatagramPacket) return message.content.readableBytes
    if (message instanceof WebSocketFrame) return message.content.readableBytes

    return 0
  }

  /**
   * Sends held writes on in order
   * @param context old slot to write through
   */
  public handlerRemoved(context: HandlerContext): void {
    const lane = this.lanes.get(context.channel)
    if (lane === undefined) return

    this.lanes.delete(context.channel)
    if (lane.timer !== null) clearTimeout(lane.timer)

    lane.timer = null
    this.forward(lane, lane.held.length)
    lane.wake?.()
  }

  /**
   * Fails held writes and stops the timers
   * @param context channel going away
   */
  public override channelInactive(context: HandlerContext): Promise<void> {
    const lane = this.lanes.get(context.channel)
    if (lane !== undefined) this.drop(lane)

    return context.fireChannelInactive()
  }

  /**
   * Holds the message until the read rate allows it
   * @param context the channel's context
   * @param message the message
   */
  public override channelRead(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    if (this.reads.limit === 0) return context.fireChannelRead(message)

    const lane = this.lanes.get(context.channel) ?? this.open(context)
    const total = context.channel.bytesRead
    const bytes = total - lane.seen
    lane.seen = total

    const wait = this.delay(this.reads.take(bytes))
    if (wait === 0) return context.fireChannelRead(message)

    return this.pause(lane, wait).then((): Promise<void> =>
      context.fireChannelRead(message),
    )
  }

  /**
   * Holds the write until the write rate allows it
   * @param context the channel's context
   * @param message the message
   */
  public override write(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    if (this.writes.limit === 0) return context.write(message)

    const wait = this.delay(
      this.writes.take(TrafficShapingHandler.sizeOf(message)),
    )
    if (wait === 0 && this.waiting === 0) return context.write(message)

    const lane = this.lanes.get(context.channel)
    if (wait === 0 && (lane === undefined || lane.held.length === 0)) {
      return context.write(message)
    }

    return this.hold(lane ?? this.open(context), message, wait)
  }

  /**
   * Passes the flush on
   * @param context the channel's context
   */
  public override flush(context: HandlerContext): Promise<void> {
    if (this.waiting === 0) return context.flush()

    const lane = this.lanes.get(context.channel)
    if (lane !== undefined && lane.held.length > 0) lane.flush = true
    return context.flush()
  }

  /**
   * Starts keeping state for a channel
   * @param context the channel's context
   */
  private open(context: HandlerContext): Lane {
    const lane: Lane = {
      context,
      held: [],
      seen: 0,
      timer: null,
      flush: false,
      wake: null,
    }

    this.lanes.set(context.channel, lane)
    return lane
  }

  /**
   * Queues a write
   * @param lane the channel's state
   * @param message the message
   * @param wait milliseconds the bucket asked for
   */
  private hold(lane: Lane, message: unknown, wait: number): Promise<void> {
    if (message instanceof ByteBuf) message.detach()

    const last = lane.held[lane.held.length - 1]
    const due = Math.max(performance.now() + wait, last?.due ?? 0)
    const result = Promise.withResolvers<undefined>()
    lane.held.push({ message, due, result })
    this.waiting += 1
    if (lane.timer === null) this.arm(lane, wait)

    return result.promise
  }

  /**
   * Arms the lane's timer
   * @param lane the channel's state
   * @param delay milliseconds to the oldest held write
   */
  private arm(lane: Lane, delay: number): void {
    lane.timer = setTimeout((): void => {
      lane.timer = null
      this.release(lane)
    }, delay)
  }

  /**
   * Sends every held write that's due
   * @param lane the channel's state
   */
  private release(lane: Lane): void {
    const now = performance.now() + 1

    let count = 0
    for (const entry of lane.held) {
      if (entry.due > now) break
      count += 1
    }

    this.forward(lane, count)

    const next = lane.held[0]
    if (next !== undefined) {
      this.arm(lane, Math.max(1, next.due - now))
      return
    }

    if (this.reads.limit === 0) this.lanes.delete(lane.context.channel)
  }

  /**
   * Passes the oldest held writes on
   * @param lane the channel's state
   * @param count how many to send
   */
  private forward(lane: Lane, count: number): void {
    const context = lane.context
    const entries = lane.held.splice(0, count)
    this.waiting -= entries.length

    for (const entry of entries) {
      context.write(entry.message).then(
        (): void => {
          entry.result.resolve(undefined)
        },
        (error: unknown): void => {
          entry.result.reject(error)
        },
      )
    }

    if (lane.flush && entries.length > 0) void context.flush()
    if (lane.held.length === 0) lane.flush = false
  }

  /**
   * Fails everything still held
   * @param lane the channel's state
   */
  private drop(lane: Lane): void {
    this.lanes.delete(lane.context.channel)
    if (lane.timer !== null) clearTimeout(lane.timer)

    lane.timer = null
    this.waiting -= lane.held.length
    for (const entry of lane.held.splice(0)) {
      entry.result.reject(new Error('Channel is closed'))
    }

    lane.wake?.()
  }

  /**
   * Waits out a read delay
   * @param lane the channel's state
   * @param wait how long in ms
   */
  private pause(lane: Lane, wait: number): Promise<void> {
    const result = Promise.withResolvers<undefined>()
    const until = performance.now() + wait

    let timer: Timer | null = null
    const done = (): void => {
      if (timer !== null) clearTimeout(timer)

      lane.wake = null
      result.resolve(undefined)
    }
    const tick = (): void => {
      const left = until - performance.now()
      if (left <= 0 || !lane.context.channel.isActive) {
        done()
        return
      }

      timer = setTimeout(tick, Math.min(left, TrafficShapingHandler.poll))
    }

    lane.wake = done
    tick()
    return result.promise
  }

  /**
   * Caps a wait
   * @param wait milliseconds asked for
   */
  private delay(wait: number): number {
    return wait <= 0 ? 0 : Math.min(Math.ceil(wait), this.maxDelay)
  }
}

/**
 * Shapes one channel, so each pipeline gets its own
 * @class
 */
export class ChannelTrafficShapingHandler extends TrafficShapingHandler {
  /**
   * Sets the limits for one channel
   * @param options the limits
   */
  public constructor(options: TrafficShapingOptions) {
    super(options)
  }
}

/**
 * Shapes every channel it's added to against one shared limit
 * @class
 */
export class GlobalTrafficShapingHandler extends TrafficShapingHandler {
  /**
   * Sets the limits for the whole server
   * @param options the limits
   */
  public constructor(options: TrafficShapingOptions) {
    super(options)
  }
}
