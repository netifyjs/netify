import { InboundHandlerAdapter } from '../handler/index.ts'
import type { HandlerContext } from '../context/index.ts'

/**
 * Base for handlers that only care about one message type
 * @class
 */
export abstract class SimpleInboundHandler<I> extends InboundHandlerAdapter {
  /**
   * Routes matching messages to messageReceived and forwards anything else
   * @param context where non-matching messages get forwarded
   * @param message whatever came in
   */
  public override channelRead(
    context: HandlerContext,
    message: unknown,
  ): void | Promise<void> {
    if (!this.accepts(message)) return context.fireChannelRead(message)

    return this.messageReceived(context, message)
  }

  /**
   * Type guard that decides what this handler picks up
   * @param message anything from the previous handler
   */
  protected abstract accepts(message: unknown): message is I

  /**
   * Where subclasses do their actual work
   * @param context this handler's spot in the pipeline
   * @param message already narrowed to the type we want
   */
  protected abstract messageReceived(
    context: HandlerContext,
    message: I,
  ): void | Promise<void>
}
