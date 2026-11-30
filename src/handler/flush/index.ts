import { DuplexHandlerAdapter } from '../../channel/handler/duplex/index.ts'
import type {} from '../../channel/handler/index.ts'
import type { HandlerContext } from '../../channel/context/index.ts'
import { resolved } from '../../channel/resolved/index.ts'

/**
 * Knobs for how aggressively flushes get batched
 */
export type FlushConsolidationOptions = {
  /**
   * How many flushes to sit on mid-read before letting one through, 256 by default
   */
  readonly explicitFlushAfterFlushes?: number

  /**
   * Also batch flushes outside reads, one per microtask, off by default
   */
  readonly consolidateWhenNoReadInProgress?: boolean
}

/**
 * Cuts down on syscalls when handlers flush after every little write
 * @class
 */
export class FlushConsolidationHandler extends DuplexHandlerAdapter {
  /**
   * Resolved explicitFlushAfterFlushes
   */
  private readonly limit: number

  /**
   * Resolved consolidateWhenNoReadInProgress
   */
  private readonly outsideReads: boolean

  /**
   * Flushes we've swallowed since the last one that went through
   */
  private held: number

  /**
   * True between channelRead and channelReadComplete
   */
  private reading: boolean

  /**
   * Reads still being handled
   */
  private unfinished: number

  /**
   * Counts a read back down
   */
  private readonly finished: () => void

  /**
   * Stops us queuing more than one microtask flush at a time
   */
  private scheduled: boolean

  /**
   * Shared promise for everyone whose flush we're sitting on
   */
  private waiting: PromiseWithResolvers<undefined> | null

  /**
   * Batches flushes for one connection
   * @param options batching settings, all optional
   */
  public constructor(options: FlushConsolidationOptions = {}) {
    super()

    const limit = options.explicitFlushAfterFlushes ?? 256
    if (!Number.isInteger(limit) || limit < 1) {
      throw new RangeError('Flush limit is invalid')
    }

    this.limit = limit
    this.outsideReads = options.consolidateWhenNoReadInProgress ?? false
    this.held = 0
    this.reading = false
    this.unfinished = 0
    this.scheduled = false
    this.waiting = null
    this.finished = (): void => {
      this.unfinished -= 1
    }
  }

  /**
   * Marks a read in progress
   * @param context where the read carries on
   * @param message whatever came in
   */
  public override channelRead(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    this.reading = true

    const result = context.fireChannelRead(message)
    if (result === resolved) return result

    this.unfinished += 1
    this.release(context)
    return result.finally(this.finished)
  }

  /**
   * End of the read batch, so anything we held goes out now
   * @param context where the event carries on
   */
  public override channelReadComplete(context: HandlerContext): Promise<void> {
    this.reading = false

    this.release(context)
    return context.fireChannelReadComplete()
  }

  /**
   * Last chance to get held writes out before the channel goes
   * @param context where the event carries on
   */
  public override channelInactive(context: HandlerContext): Promise<void> {
    this.release(context)

    return context.fireChannelInactive()
  }

  /**
   * Don't strand held flushes if we're pulled out of the pipeline
   * @param context our old slot, still good for one last flush
   */
  public handlerRemoved(context: HandlerContext): void {
    this.release(context)
  }

  /**
   * Swallows the flush if we can batch it, otherwise lets it through
   * @param context where real flushes get sent
   */
  public override flush(context: HandlerContext): Promise<void> {
    if (this.reading && this.unfinished === 0) {
      this.held += 1
      if (this.held < this.limit) return this.hold()
      return this.forward(context)
    }

    if (!this.outsideReads) return this.forward(context)

    this.held += 1
    const promise = this.hold()
    if (!this.scheduled) {
      this.scheduled = true
      queueMicrotask((): void => {
        this.scheduled = false
        this.release(context)
      })
    }

    return promise
  }

  /**
   * Does one real flush and settles everyone who was waiting on it
   * @param context where the flush gets sent
   */
  private forward(context: HandlerContext): Promise<void> {
    const waiting = this.waiting
    this.held = 0
    this.waiting = null

    const flushed = context.flush()
    if (waiting !== null) {
      flushed.then(
        (): void => {
          waiting.resolve(undefined)
        },
        (error: unknown): void => {
          waiting.reject(error)
        },
      )
    }

    return flushed
  }

  /**
   * Passes the flush on
   * @param context where the flush gets sent
   */
  private release(context: HandlerContext): void {
    if (this.held > 0) void this.forward(context)
  }

  /**
   * Hands out the shared waiting promise, creating it on first use
   */
  private hold(): Promise<void> {
    if (this.waiting !== null) return this.waiting.promise

    const waiting = Promise.withResolvers<undefined>()
    void waiting.promise.catch((): undefined => undefined)
    this.waiting = waiting
    return waiting.promise
  }
}
