import { OutboundHandlerAdapter } from '../../channel/handler/outbound/index.ts'
import type { HandlerContext } from '../../channel/context/index.ts'
import { EncoderError } from '../error/index.ts'
import type { ByteBuf } from '../../buffer/index.ts'

/**
 * Base for encoders that turn one kind of message into a ByteBuf
 * @class
 */
export abstract class MessageToByteEncoder<T> extends OutboundHandlerAdapter {
  /**
   * Encodes messages it accepts and lets the rest through untouched
   * @param context where the bytes get written
   * @param message anything heading out
   */
  public override write(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    if (!this.accepts(message)) return context.write(message)

    let out: ByteBuf
    try {
      out = this.encode(context, message)
    } catch (error) {
      return Promise.reject(MessageToByteEncoder.wrap(error))
    }

    return context.write(out)
  }

  /**
   * Encodes and writes without a promise, false for other messages
   * @param context where the bytes get written
   * @param message anything heading out
   */
  public writeSync(context: HandlerContext, message: unknown): boolean {
    if (!this.accepts(message)) return false

    let out: ByteBuf
    try {
      out = this.encode(context, message)
    } catch (error) {
      throw MessageToByteEncoder.wrap(error)
    }

    context.writeSync(out)
    return true
  }

  /**
   * Wraps anything thrown in an EncoderError
   * @param error anything encode threw
   */
  private static wrap(error: unknown): EncoderError {
    if (error instanceof EncoderError) return error

    return new EncoderError('Encoding failed', { cause: error })
  }

  /**
   * Says whether a message is one this encoder should handle
   * @param message the outbound message
   */
  protected abstract accepts(message: unknown): message is T

  /**
   * Turns an accepted message into bytes, throw to fail the write
   * @param context the handler's context
   * @param message one that passed accepts
   */
  protected abstract encode(context: HandlerContext, message: T): ByteBuf
}
