import { OutboundHandlerAdapter } from '../../../channel/handler/outbound/index.ts'
import { EncoderError } from '../../../error/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'

/**
 * Base for encoders that turn one message into one or more others
 * @class
 */
export abstract class MessageToMessageEncoder<
  I,
  O = unknown,
> extends OutboundHandlerAdapter {
  /**
   * Output array kept between writes, or null
   */
  private spare: O[] | null

  /**
   * Starts with an empty output array
   */
  public constructor() {
    super()

    this.spare = []
  }

  /**
   * Encodes messages it accepts and lets the rest through
   * @param context where the results get written
   * @param message anything heading out
   */
  public override write(context: HandlerContext, message: unknown): void {
    if (!this.accepts(message)) {
      context.write(message)
      return
    }

    const out = this.spare ?? []
    this.spare = null
    try {
      const failure = this.fill(context, message, out)
      if (failure !== null) throw failure

      for (const encoded of out) context.write(encoded)
    } finally {
      out.length = 0
      this.spare = out
    }
  }

  /**
   * Runs encode, returning the error or null
   * @param context handler context
   * @param message one that passed accepts
   * @param out where the results go
   */
  private fill(
    context: HandlerContext,
    message: I,
    out: O[],
  ): EncoderError | null {
    try {
      this.encode(context, message, out)
    } catch (error) {
      return error instanceof EncoderError
        ? error
        : new EncoderError('Encoding failed', { cause: error })
    }

    return out.length === 0 ? new EncoderError('Encoder wrote nothing') : null
  }

  /**
   * Says whether a message is one this encoder should handle
   * @param message the outbound message
   */
  protected abstract accepts(message: unknown): message is I

  /**
   * Must push at least one message or the write fails
   * @param context the handler's context
   * @param message one that passed accepts
   * @param out push the results here
   */
  protected abstract encode(context: HandlerContext, message: I, out: O[]): void
}
