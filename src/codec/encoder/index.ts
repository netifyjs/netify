import { OutboundHandlerAdapter } from '../../channel/handler/outbound/index.ts'
import type { HandlerContext } from '../../channel/context/index.ts'
import { EncoderError } from '../../error/index.ts'
import type { ByteBuf } from '../../buffer/index.ts'

/**
 * Base for encoders that turn one kind of message into bytes
 * @class
 */
export abstract class MessageToByteEncoder<T> extends OutboundHandlerAdapter {
  /**
   * Encodes messages it accepts and passes the rest on
   * @param context where bytes go
   * @param message what was written
   */
  public override write(context: HandlerContext, message: unknown): void {
    if (!this.accepts(message)) {
      context.write(message)
      return
    }

    try {
      if (context.writesToSocket && this.stage(context, message)) return

      this.encodeTo(context, message)
    } catch (error) {
      throw MessageToByteEncoder.wrap(error)
    }
  }

  /**
   * Whether a message is the kind it encodes
   * @param message what was written
   */
  protected abstract accepts(message: unknown): message is T

  /**
   * Turns a message into bytes
   * @param context the connection
   * @param message the message
   */
  protected abstract encode(context: HandlerContext, message: T): ByteBuf

  /**
   * Most bytes a message takes written in place, or -1 to encode it the usual way
   * @param message the message
   */
  protected measure?(message: T): number

  /**
   * Writes a measured message in place and says how many bytes it took
   * @param message the message
   * @param target where it goes
   * @param offset where it starts
   */
  protected encodeInto?(message: T, target: Uint8Array, offset: number): number

  /**
   * Encodes and writes on, the usual way
   * @param context where bytes go
   * @param message the message
   */
  protected encodeTo(context: HandlerContext, message: T): void {
    context.write(this.encode(context, message))
  }

  /**
   * Writes a message straight into the channel's staging slab, false if it can't
   * @param context next to the socket
   * @param message the message
   */
  private stage(context: HandlerContext, message: T): boolean {
    if (this.encodeInto === undefined) return false

    const size = this.measure?.(message) ?? -1
    if (size < 0) return false

    const channel = context.channel
    const offset = channel.reserve(size)
    if (offset < 0) return false

    let taken = -1
    try {
      taken = this.encodeInto(message, channel.stagingBuffer, offset)
    } finally {
      channel.commit(taken < 0 ? size : size - taken)
    }

    return taken >= 0
  }

  /**
   * Wraps anything encoding threw
   * @param error what it threw
   */
  private static wrap(error: unknown): EncoderError {
    if (error instanceof EncoderError) return error

    return new EncoderError('Encoding failed', { cause: error })
  }
}
