import type { HandlerContext } from '../../channel/context/index.ts'
import { InboundHandlerAdapter } from '../../channel/handler/inbound/index.ts'
import { RingQueue } from '../../queue/index.ts'
import type { WorkerPool } from '../../worker/pool/index.ts'
import type { Transferable } from 'bun'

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

  /**
   * Picks the buffers to move to the thread rather than copy
   * @param message a job's input
   */
  readonly transfer?: (message: I) => readonly Transferable[]
}

/**
 * What a queued step hands on
 */
type StepKind = 'read' | 'complete' | 'inactive' | 'error'

/**
 * One thing waiting its turn to go down the pipeline
 */
type Step = {
  /**
   * What it hands on
   */
  kind: StepKind

  /**
   * The message or error, once known
   */
  value: unknown

  /**
   * Whether it can go now
   */
  ready: boolean

  /**
   * Whether it came from the pool
   */
  readonly job: boolean
}

/**
 * Runs heavy work on worker threads and passes results on in arrival order
 * @class
 */
export class OffloadHandler<I, O> extends InboundHandlerAdapter {
  /**
   * 16 jobs per connection before reads pause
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
   * Picks what to move to the thread, or null
   */
  private readonly moved: ((message: I) => readonly Transferable[]) | null

  /**
   * Steps in arrival order, oldest first
   */
  private readonly steps: RingQueue<Step>

  /**
   * Jobs started and not yet delivered
   */
  private inFlight: number

  /**
   * Whether this handler paused the channel's reads
   */
  private paused: boolean

  /**
   * Whether it's waiting on the pool for room
   */
  private waitingForRoom: boolean

  /**
   * Make one per connection, the pool can be shared
   * @param options pool, filter and in-flight cap
   */
  public constructor(options: OffloadOptions<I, O>) {
    super()

    this.pool = options.pool
    this.takes = options.accepts
    this.maxInFlight = options.maxInFlight ?? OffloadHandler.defaultMaxInFlight
    this.moved = options.transfer ?? null
    this.steps = new RingQueue<Step>()
    this.inFlight = 0
    this.paused = false
    this.waitingForRoom = false
  }

  /**
   * Starts the job now and delivers its result after everything before it
   * @param context where results go
   * @param message whatever came in
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    if (!this.takes(message)) {
      if (this.steps.length === 0) context.fireChannelRead(message)
      else
        this.steps.push({
          kind: 'read',
          value: message,
          ready: true,
          job: false,
        })
      return
    }

    const step: Step = { kind: 'read', value: null, ready: false, job: true }
    const job = this.pool.isFull ? this.runLater(message) : this.start(message)
    this.steps.push(step)
    this.inFlight += 1

    job.then(
      (result: O): void => {
        step.value = result
        this.settle(context, step)
      },
      (error: unknown): void => {
        step.kind = 'error'
        step.value = error
        this.settle(context, step)
      },
    )

    if (this.inFlight >= this.maxInFlight || this.pool.isFull) {
      this.hold(context)
    }
  }

  /**
   * Lines up behind pending results so a flush here covers them
   * @param context where to pass it
   */
  public override channelReadComplete(context: HandlerContext): void {
    if (this.steps.length === 0) {
      context.fireChannelReadComplete()
      return
    }

    this.steps.push({ kind: 'complete', value: null, ready: true, job: false })
  }

  /**
   * Delivers what's pending before passing deactivation on
   * @param context where to pass it
   */
  public override channelInactive(context: HandlerContext): void {
    if (this.steps.length === 0) {
      context.fireChannelInactive()
      return
    }

    this.steps.push({ kind: 'inactive', value: null, ready: true, job: false })
  }

  /**
   * Hands a job to the pool
   * @param message the job's input
   */
  private start(message: I): Promise<O> {
    const moved = this.moved

    return moved === null
      ? this.pool.run(message)
      : this.pool.run(message, moved(message))
  }

  /**
   * Hands a job to the pool once it has space
   * @param message the job's input
   */
  private async runLater(message: I): Promise<O> {
    while (this.pool.isFull) await this.pool.room()

    return this.start(message)
  }

  /**
   * Marks a job done and hands on everything that's ready
   * @param context where results go
   * @param step the finished job
   */
  private settle(context: HandlerContext, step: Step): void {
    step.ready = true

    try {
      this.drain(context)
      this.relieve(context)
    } catch (error) {
      context.pipeline.fireExceptionCaught(error)
    }
  }

  /**
   * Hands on ready steps from the front, in order
   * @param context where they go
   */
  private drain(context: HandlerContext): void {
    const steps = this.steps

    while (steps.peek()?.ready === true) {
      const step = steps.shift()
      if (step === undefined) return
      if (step.job) this.inFlight -= 1

      switch (step.kind) {
        case 'read':
          context.fireChannelRead(step.value)
          break
        case 'error':
          context.fireExceptionCaught(step.value)
          break
        case 'complete':
          context.fireChannelReadComplete()
          break
        case 'inactive':
          context.fireChannelInactive()
          break
      }
    }
  }

  /**
   * Pauses the channel's reads
   * @param context its slot
   */
  private hold(context: HandlerContext): void {
    if (this.paused) return

    this.paused = true
    context.channel.pauseReads()
  }

  /**
   * Resumes reads once the connection and the pool have room
   * @param context its slot
   */
  private relieve(context: HandlerContext): void {
    if (!this.paused || this.inFlight >= this.maxInFlight) return
    if (this.pool.isFull) {
      this.awaitRoom(context)
      return
    }

    this.paused = false
    context.channel.resumeReads()
  }

  /**
   * Tries resuming again once the pool frees up
   * @param context its slot
   */
  private awaitRoom(context: HandlerContext): void {
    if (this.waitingForRoom) return

    this.waitingForRoom = true
    this.pool.room().then(
      (): void => {
        this.waitingForRoom = false
        this.relieve(context)
      },
      (error: unknown): void => {
        this.waitingForRoom = false
        context.pipeline.fireExceptionCaught(error)
      },
    )
  }
}
