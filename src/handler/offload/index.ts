import type { HandlerContext } from '../../channel/context/index.ts'
import { InboundHandlerAdapter } from '../../channel/handler/inbound/index.ts'
import { resolved } from '../../channel/resolved/index.ts'
import type { WorkerPool } from '../../worker/pool/index.ts'

/**
 * Settings for handing work to a pool
 */
export type OffloadOptions<I, O> = {
  /**
   * The worker threads that do the work
   */
  readonly pool: WorkerPool<I, O>

  /**
   * Picks the messages worth sending off, the rest pass straight through
   * @param message whatever came in
   */
  readonly accepts: (message: unknown) => message is I

  /**
   * Jobs one connection can have running before reads pause, 16 by default
   */
  readonly maxInFlight?: number
}

/**
 * Runs heavy work on worker threads and passes results on in arrival order
 * @class
 */
export class OffloadHandler<I, O> extends InboundHandlerAdapter {
  /**
   * 16 jobs per connection before we push back on the socket
   */
  public static readonly defaultMaxInFlight: number = 16

  /**
   * Where the work runs
   */
  private readonly pool: WorkerPool<I, O>

  /**
   * Which messages go to the pool
   */
  private readonly takes: (message: unknown) => message is I

  /**
   * Cap on running jobs for this connection
   */
  private readonly maxInFlight: number

  /**
   * Settles once everything handed on so far has been delivered
   */
  private tail: Promise<void>

  /**
   * Jobs started and not yet delivered
   */
  private inFlight: number

  /**
   * Make one per connection, the pool can be shared
   * @param options pool, filter and in-flight cap
   */
  public constructor(options: OffloadOptions<I, O>) {
    super()

    this.pool = options.pool
    this.takes = options.accepts
    this.maxInFlight = options.maxInFlight ?? OffloadHandler.defaultMaxInFlight
    this.tail = resolved
    this.inFlight = 0
  }

  /**
   * Catches a refused job
   */
  private static readonly ignore: () => undefined = (): undefined => undefined

  /**
   * Starts the job now, delivers its result after everything before it
   * @param context where results go
   * @param message whatever came in
   */
  public override channelRead(
    context: HandlerContext,
    message: unknown,
  ): void | Promise<void> {
    if (!this.takes(message)) {
      return this.after(context, (): Promise<void> =>
        context.fireChannelRead(message),
      )
    }

    const job = this.pool.run(message)
    void job.catch(OffloadHandler.ignore)

    this.inFlight += 1
    const delivered = this.after(context, async (): Promise<void> => {
      try {
        await context.fireChannelRead(await job)
      } finally {
        this.inFlight -= 1
      }
    })
    return this.inFlight >= this.maxInFlight ? delivered : undefined
  }

  /**
   * Lines up behind pending results so a flush here covers them, without blocking reads
   * @param context where to pass it
   */
  public override channelReadComplete(context: HandlerContext): void {
    void this.after(context, (): Promise<void> =>
      context.fireChannelReadComplete(),
    )
  }

  /**
   * Delivers what's pending before passing deactivation on
   * @param context where to pass it
   */
  public override channelInactive(context: HandlerContext): Promise<void> {
    return this.after(context, (): Promise<void> =>
      context.fireChannelInactive(),
    )
  }

  /**
   * Queues a step behind everything already handed on, errors go to the pipeline
   * @param context where errors get reported
   * @param step what to run once it's this step's turn
   */
  private after(
    context: HandlerContext,
    step: () => Promise<void>,
  ): Promise<void> {
    const next = this.tail
      .then(step)
      .catch((error: unknown): Promise<void> =>
        context.fireExceptionCaught(error),
      )

    this.tail = next
    return next
  }
}
