import type { HandlerContext } from '../context/slot/index.ts'
import { InboundHandlerAdapter } from '../handler/inbound/index.ts'
import type { Outcome } from '../handler/outcome/index.ts'

/**
 * Inbound handler for one kind of message, passing everything else on
 * @class
 */
export abstract class SimpleInboundHandler<I> extends InboundHandlerAdapter {
  /**
   * Takes messages it accepts and passes the rest on
   * @param context where to pass things on
   * @param message whatever came in
   */
  public override channelRead(
    context: HandlerContext,
    message: unknown,
  ): Outcome {
    if (!this.accepts(message)) {
      context.fireChannelRead(message)
      return
    }

    return this.messageReceived(context, message)
  }

  /**
   * Whether a message is the kind it handles
   * @param message whatever came in
   */
  protected abstract accepts(message: unknown): message is I

  /**
   * Handles one message of its kind
   * @param context where to pass things on
   * @param message the message
   */
  protected abstract messageReceived(
    context: HandlerContext,
    message: I,
  ): Outcome
}
