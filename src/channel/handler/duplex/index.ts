import type { HandlerContext } from '../../context/index.ts'
import type { InboundHandler, OutboundHandler } from '../index.ts'

/**
 * Base for handlers that see both directions, passes everything on until you override it
 * @class
 */
export class DuplexHandlerAdapter<I = unknown, O = unknown>
  implements InboundHandler<I>, OutboundHandler<O>
{
  /**
   * Passes activation on
   * @param context where to pass it
   */
  public channelActive(context: HandlerContext): void | Promise<void> {
    return context.fireChannelActive()
  }

  /**
   * Passes deactivation on
   * @param context where to pass it
   */
  public channelInactive(context: HandlerContext): void | Promise<void> {
    return context.fireChannelInactive()
  }

  /**
   * Passes the message on untouched
   * @param context where to pass it
   * @param message whatever came in
   */
  public channelRead(
    context: HandlerContext,
    message: I,
  ): void | Promise<void> {
    return context.fireChannelRead(message)
  }

  /**
   * Passes the end of a read batch on
   * @param context where to pass it
   */
  public channelReadComplete(context: HandlerContext): void | Promise<void> {
    return context.fireChannelReadComplete()
  }

  /**
   * Passes the writability change on
   * @param context where to pass it
   */
  public channelWritabilityChanged(
    context: HandlerContext,
  ): void | Promise<void> {
    return context.fireChannelWritabilityChanged()
  }

  /**
   * Passes the event on
   * @param context where to pass it
   * @param event your own event object
   */
  public userEventTriggered(
    context: HandlerContext,
    event: unknown,
  ): void | Promise<void> {
    return context.fireUserEventTriggered(event)
  }

  /**
   * Passes the error on, the tail logs it if nobody handles it
   * @param context where to pass it
   * @param error whatever was thrown
   */
  public exceptionCaught(
    context: HandlerContext,
    error: unknown,
  ): void | Promise<void> {
    return context.fireExceptionCaught(error)
  }

  /**
   * Passes the write on untouched
   * @param context where to pass it
   * @param message what's being sent
   */
  public write(context: HandlerContext, message: O): Promise<void> {
    return context.write(message)
  }

  /**
   * Passes the flush on
   * @param context where to pass it
   */
  public flush(context: HandlerContext): Promise<void> {
    return context.flush()
  }

  /**
   * Passes the close on
   * @param context where to pass it
   */
  public close(context: HandlerContext): Promise<void> {
    return context.close()
  }
}
