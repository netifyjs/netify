import type { Transferable } from 'node:worker_threads'

import { ByteBuf } from '../../buffer/index.ts'
import type { HandlerContext } from '../../channel/context/index.ts'
import { InboundHandlerAdapter } from '../../channel/handler/inbound/index.ts'
import { BinaryWebSocketFrame } from '../../codec/websocket/frame/binary/index.ts'
import { TextWebSocketFrame } from '../../codec/websocket/frame/text/index.ts'
import { DatagramPacket } from '../../datagram/packet/index.ts'
import { RingQueue } from '../../queue/index.ts'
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
 * Message held across asynchronous deferral and whether it needs release
 */
type Preserved = {
  /**
   * Message to deliver or pass to the pool
   */
  readonly value: unknown

  /**
   * Whether value holds an extra pooled reference
   */
  readonly retained: boolean
}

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

  /**
   * Whether value is a pooled ByteBuf retained by this handler
   */
  readonly retained: boolean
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
   * Whether this handler has been removed from its pipeline
   */
  private removed: boolean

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
    this.removed = false
  }

  /**
   * Starts the job now and delivers its result after everything before it
   * @param context where results go
   * @param message whatever came in
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    if (!this.takes(message)) {
      if (this.steps.length === 0) {
        context.fireChannelRead(message)
      } else {
        const preserved = OffloadHandler.preserve(message)
        this.steps.push({
          kind: 'read',
          value: preserved.value,
          ready: true,
          job: false,
          retained: preserved.retained,
        })
      }

      return
    }

    const preserved = OffloadHandler.preserve(message)
    const input = preserved.value as I
    const step: Step = {
      kind: 'read',
      value: null,
      ready: false,
      job: true,
      retained: false,
    }

    let job: Promise<O>
    try {
      job = this.pool.isFull ? this.runLater(input) : this.start(input)
    } catch (error) {
      if (preserved.retained) OffloadHandler.release(preserved.value)
      throw error
    }

    this.steps.push(step)
    this.inFlight += 1

    job.then(
      (result: O): void => {
        if (preserved.retained) OffloadHandler.release(preserved.value)
        step.value = result
        this.settle(context, step)
      },
      (error: unknown): void => {
        if (preserved.retained) OffloadHandler.release(preserved.value)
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

    this.steps.push({
      kind: 'complete',
      value: null,
      ready: true,
      job: false,
      retained: false,
    })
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

    this.steps.push({
      kind: 'inactive',
      value: null,
      ready: true,
      job: false,
      retained: false,
    })
  }

  /**
   * Releases queued buffers and resumes reads if this handler paused them
   * @param context pipeline slot being removed
   */
  public handlerRemoved(context: HandlerContext): void {
    this.removed = true
    this.inFlight = 0
    while (!this.steps.isEmpty) {
      const step = this.steps.shift()
      if (step?.retained === true) OffloadHandler.release(step.value)
    }

    if (this.paused) {
      this.paused = false
      context.channel.resumeReads()
    }
  }

  /**
   * Keeps a pooled or borrowed message valid across asynchronous deferral
   * @param message inbound message being queued or offloaded
   */
  private static preserve(message: unknown): Preserved {
    if (message instanceof ByteBuf) {
      if (message.sharesBacking) {
        return { value: message.copy(), retained: false }
      }

      if (message.pooled) {
        message.retain()
        return { value: message, retained: true }
      }

      return { value: message, retained: false }
    }

    if (message instanceof TextWebSocketFrame) {
      return {
        value: new TextWebSocketFrame(message.text(), message.finalFragment),
        retained: false,
      }
    }

    if (message instanceof BinaryWebSocketFrame) {
      if (message.content.sharesBacking) {
        return {
          value: new BinaryWebSocketFrame(
            message.content.copy(),
            message.finalFragment,
          ),
          retained: false,
        }
      }

      if (message.content.pooled) {
        message.content.retain()
        return { value: message, retained: true }
      }

      return { value: message, retained: false }
    }

    if (message instanceof DatagramPacket) {
      if (message.content.sharesBacking) {
        return {
          value: new DatagramPacket(
            message.content.copy(),
            message.recipient,
            message.sender,
          ),
          retained: false,
        }
      }

      if (message.content.pooled) {
        message.content.retain()
        return { value: message, retained: true }
      }

      return { value: message, retained: false }
    }

    return { value: message, retained: false }
  }

  /**
   * Releases a pooled message retained by preserve
   * @param value retained message
   */
  private static release(value: unknown): void {
    if (value instanceof ByteBuf) {
      value.release()
      return
    }

    if (value instanceof BinaryWebSocketFrame) {
      value.content.release()
      return
    }

    if (value instanceof DatagramPacket) {
      value.content.release()
    }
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
    if (this.removed) return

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
          try {
            context.fireChannelRead(step.value)
          } finally {
            if (step.retained) OffloadHandler.release(step.value)
          }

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
    if (this.waitingForRoom || this.removed) return

    this.waitingForRoom = true
    this.pool.room().then(
      (): void => {
        this.waitingForRoom = false
        if (!this.removed) this.relieve(context)
      },
      (error: unknown): void => {
        this.waitingForRoom = false
        if (!this.removed) context.pipeline.fireExceptionCaught(error)
      },
    )
  }
}
