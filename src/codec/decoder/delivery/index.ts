import { ByteBuf } from '../../../buffer/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'
import type { CumulationBuffer } from '../cumulation/index.ts'

/**
 * Delivers decoded message batches, handling backpressure pauses, closes and removal
 * @class
 */
export class DeliveryQueue<O> {
  /**
   * Messages decoded and held back by a pause
   */
  private held: O[]

  /**
   * Messages of the outermost decode, or null
   */
  private batch: readonly O[] | null

  /**
   * How many of the batch went on
   */
  private position: number

  /**
   * Its place in the pipeline while a read waits to carry on, or null
   */
  private waiting: HandlerContext | null

  /**
   * Starts empty with no active batch or held messages
   */
  public constructor() {
    this.held = []
    this.batch = null
    this.position = 0
    this.waiting = null
  }

  /**
   * True if paused messages are waiting to go downstream
   */
  public get hasHeld(): boolean {
    return this.held.length > 0
  }

  /**
   * True if a read is deferred for backpressure resumption
   */
  public get isWaiting(): boolean {
    return this.waiting !== null
  }

  /**
   * Whether reads paused on a live channel
   * @param context the connection
   */
  public static stopped(context: HandlerContext): boolean {
    const channel = context.channel
    return channel.isReadPaused && channel.isActive
  }

  /**
   * Clears any deferred read registration
   */
  public clearWaiting(): void {
    this.waiting = null
  }

  /**
   * Takes the deferred context and clears the waiting slot, or null
   */
  public takeWaiting(): HandlerContext | null {
    const context = this.waiting
    this.waiting = null
    return context
  }

  /**
   * Asks the channel to carry this read on once reads resume
   * @param context the connection
   * @param hasReadable whether unread bytes remain in cumulation
   * @param proceed resume callback
   */
  public defer(
    context: HandlerContext,
    hasReadable: boolean,
    proceed: () => void,
  ): void {
    if (this.waiting !== null) return
    if (this.held.length === 0 && !hasReadable) return

    this.waiting = context
    context.channel.deferRead(proceed)
  }

  /**
   * Gives a pooled frame back, true if released back to its pool
   * @param message what went on
   */
  public static recycle(message: unknown): boolean {
    if (message instanceof ByteBuf && message.pooled) {
      return message.release() && !ByteBuf.debugFrames
    }

    return false
  }

  /**
   * Recycles and drops any messages held back by a pause
   */
  public dropHeld(): void {
    if (this.held.length === 0) return

    for (const item of this.held) DeliveryQueue.recycle(item)
    this.held = []
  }

  /**
   * Takes all paused messages and resets the queue
   */
  public takeHeld(): O[] {
    const items = this.held
    this.held = []
    return items
  }

  /**
   * Hands decoded messages on, stopping if the decoder is taken out, paused or closed
   * @param context where messages go
   * @param out what was decoded
   * @param outermost whether this is the outermost decode level
   * @param pooled whether pooled frame recycling is enabled
   * @param buffer cumulation state to update on close or pause
   */
  public deliver(
    context: HandlerContext,
    out: O[],
    outermost: boolean,
    pooled: boolean,
    buffer: CumulationBuffer,
  ): void {
    const tracked = outermost && this.batch === null
    const channel = context.channel
    const openBefore = channel.isOpen
    if (tracked) this.batch = out

    for (let index = 0; index < out.length; index++) {
      if (tracked) this.position = index + 1

      const message = out[index]
      context.fireChannelRead(message)
      if (pooled && !DeliveryQueue.recycle(message)) {
        buffer.detachTailOf(message)
      }

      if (tracked && this.batch !== out) return

      if (openBefore && !context.channel.isOpen) {
        for (let rest = index + 1; rest < out.length; rest++) {
          DeliveryQueue.recycle(out[rest])
        }

        out.length = 0
        if (tracked) this.batch = null
        buffer.drop()
        this.dropHeld()
        return
      }

      if (index + 1 < out.length && channel.isReadPaused && channel.isActive) {
        buffer.clearTails()
        this.held = out.slice(index + 1)
        if (tracked) this.batch = null
        return
      }
    }

    if (tracked) this.batch = null
  }

  /**
   * Rewinds or flushes undelivered held and active batch messages on handler removal
   * @param context pipeline slot leaving the pipeline
   * @param input cumulation buffer captured before removal, or null
   * @param rewind optional callback to restore reader index to an undelivered message
   */
  public drainRemoved(
    context: HandlerContext,
    input: ByteBuf | null,
    rewind: ((source: ByteBuf, message: O) => boolean) | null,
  ): void {
    const held = this.held
    this.held = []
    if (
      held.length > 0 &&
      input !== null &&
      rewind?.(input, held[0] as O) === true
    ) {
      for (const message of held) DeliveryQueue.recycle(message)
    } else {
      for (const message of held) context.fireChannelRead(message)
    }

    const batch = this.batch
    this.batch = null
    if (batch !== null && this.position < batch.length) {
      if (
        input !== null &&
        rewind?.(input, batch[this.position] as O) === true
      ) {
        for (let rest = this.position; rest < batch.length; rest++) {
          DeliveryQueue.recycle(batch[rest])
        }
      } else {
        for (let rest = this.position; rest < batch.length; rest++) {
          const item = batch[rest]
          context.fireChannelRead(item)
          DeliveryQueue.recycle(item)
        }
      }
    }
  }
}
