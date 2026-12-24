import { InboundHandlerAdapter } from '../../../channel/handler/inbound/index.ts'
import { DecoderError } from '../../../error/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'

/**
 * Base for decoders that turn one message into zero or more others
 * @class
 */
export abstract class MessageToMessageDecoder<
  I,
  O = unknown,
> extends InboundHandlerAdapter {
  /**
   * Output array kept between reads, or null
   */
  private spare: O[] | null

  /**
   * Starts with no output
   */
  public constructor() {
    super()

    this.spare = []
  }

  /**
   * Decodes messages it accepts and lets the rest through
   * @param context where decoded messages go
   * @param message anything coming in
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    if (!this.accepts(message)) {
      context.fireChannelRead(message)
      return
    }

    const out = this.spare ?? []
    this.spare = null
    let failure: DecoderError | null = null
    try {
      this.decode(context, message, out)
    } catch (error) {
      failure =
        error instanceof DecoderError
          ? error
          : new DecoderError('Decoding failed', { cause: error })
    }

    try {
      for (const decoded of out) context.fireChannelRead(decoded)
    } finally {
      out.length = 0
      this.spare = out
    }

    if (failure !== null) throw failure
  }

  /**
   * Says whether a message is one this decoder should handle
   * @param message the inbound message
   */
  protected abstract accepts(message: unknown): message is I

  /**
   * Pushing nothing is fine, the message is then swallowed
   * @param context the handler's context
   * @param message one that passed accepts
   * @param out push the results here
   */
  protected abstract decode(context: HandlerContext, message: I, out: O[]): void
}
