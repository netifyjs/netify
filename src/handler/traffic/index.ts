import type { Channel } from '../../channel/index.ts'
import type { HandlerContext } from '../../channel/context/index.ts'
import { DuplexHandlerAdapter } from '../../channel/handler/duplex/index.ts'
import type {
  Outbound,
  OutboundEvents,
  OutboundLimits,
} from '../../channel/outbound/index.ts'
import type { RuntimeTimeout } from '../../runtime/types/index.ts'
import { TokenBucket } from './bucket/index.ts'
import { ShapedOutbound } from './outbound/index.ts'

export { TokenBucket } from './bucket/index.ts'
export { ShapedOutbound } from './outbound/index.ts'
export type { ShapingFailure } from './outbound/index.ts'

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
 * One channel's state
 */
type Lane = {
  /**
   * The handler's slot in the channel
   */
  readonly context: HandlerContext

  /**
   * Bytes read as of the last message
   */
  seen: number

  /**
   * Timer that resumes reads, or null
   */
  resume: RuntimeTimeout | null

  /**
   * Outbound side holding writes to the rate, or null
   */
  outbound: ShapedOutbound | null
}

/**
 * Slows reads and writes down to a byte rate instead of dropping them
 * @class
 */
export class TrafficShapingHandler extends DuplexHandlerAdapter {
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
   * Sets the limits
   * @param options the limits
   */
  public constructor(options: TrafficShapingOptions) {
    super()

    const maxDelay = options.maxDelay ?? 15000
    if (!Number.isFinite(maxDelay) || maxDelay < 0) {
      throw new RangeError('Delay is invalid')
    }

    this.reads = new TokenBucket(options.readLimit ?? 0, maxDelay)
    this.writes = new TokenBucket(options.writeLimit ?? 0, maxDelay)
    this.maxDelay = maxDelay
    this.lanes = new Map<Channel, Lane>()
  }

  /**
   * Size of a message as it goes out
   * @param message the message
   */
  public static sizeOf(message: unknown): number {
    return ShapedOutbound.sizeOf(message)
  }

  /**
   * Starts tracking the channel and holds its writes to the rate
   * @param context its slot in the channel
   */
  public handlerAdded(context: HandlerContext): void {
    if (this.reads.limit === 0 && this.writes.limit === 0) return

    const lane: Lane = { context, seen: 0, resume: null, outbound: null }
    this.lanes.set(context.channel, lane)
    if (this.writes.limit === 0) return

    lane.outbound = context.channel.decorate<ShapedOutbound>(
      (
        inner: Outbound,
        limits: OutboundLimits,
        events: OutboundEvents,
      ): ShapedOutbound =>
        new ShapedOutbound(
          inner,
          limits,
          events,
          this.writes,
          this.maxDelay,
          (error: unknown): void => {
            context.pipeline.fireExceptionCaught(error)
          },
        ),
    )
  }

  /**
   * Sends held writes on in order and lets reads go
   * @param context old slot
   */
  public handlerRemoved(context: HandlerContext): void {
    const lane = this.lanes.get(context.channel)
    if (lane === undefined) return

    this.lanes.delete(context.channel)
    lane.outbound?.stop()
    this.wake(lane)
  }

  /**
   * Stops the read timer, the channel drops held writes itself
   * @param context channel going away
   */
  public override channelInactive(context: HandlerContext): void {
    const lane = this.lanes.get(context.channel)
    if (lane !== undefined) {
      this.lanes.delete(context.channel)
      this.wake(lane)
    }

    context.fireChannelInactive()
  }

  /**
   * Passes the message on and pauses reads to keep under the read rate
   * @param context the channel's context
   * @param message the message
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    const lane =
      this.reads.limit === 0 ? undefined : this.lanes.get(context.channel)
    if (lane === undefined) {
      context.fireChannelRead(message)
      return
    }

    const total = context.channel.bytesRead
    const bytes = total - lane.seen
    lane.seen = total

    const wait = this.delay(this.reads.take(bytes))
    if (wait > 0 && lane.resume === null) this.suspend(lane, wait)

    context.fireChannelRead(message)
  }

  /**
   * Pauses the channel's reads for a while
   * @param lane the channel's state
   * @param wait how long in ms
   */
  private suspend(lane: Lane, wait: number): void {
    lane.context.channel.pauseReads()
    lane.resume = setTimeout((): void => {
      this.wake(lane)
    }, wait)
  }

  /**
   * Resumes reads paused by this handler
   * @param lane the channel's state
   */
  private wake(lane: Lane): void {
    if (lane.resume === null) return

    clearTimeout(lane.resume)
    lane.resume = null
    lane.context.channel.resumeReads()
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
