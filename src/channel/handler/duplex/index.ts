import type { HandlerContext } from '../../context/slot/index.ts'
import type { InboundHandler } from '../contracts/inbound/index.ts'
import type { OutboundHandler } from '../contracts/outbound/index.ts'
import type { Outcome } from '../outcome/index.ts'

/**
 * Base for handlers that see both directions and pass everything on by default
 * @class
 */
export class DuplexHandlerAdapter<I = unknown, O = unknown>
  implements InboundHandler<I>, OutboundHandler<O>
{
  /**
   * Passes activation on
   * @param context where to pass it
   */
  public channelActive(context: HandlerContext): Outcome {
    context.fireChannelActive()
  }

  /**
   * Passes deactivation on
   * @param context where to pass it
   */
  public channelInactive(context: HandlerContext): Outcome {
    context.fireChannelInactive()
  }

  /**
   * Passes the message on untouched
   * @param context where to pass it
   * @param message whatever came in
   */
  public channelRead(context: HandlerContext, message: I): Outcome {
    context.fireChannelRead(message)
  }

  /**
   * Passes the end of a read batch on
   * @param context where to pass it
   */
  public channelReadComplete(context: HandlerContext): Outcome {
    context.fireChannelReadComplete()
  }

  /**
   * Passes the writability change on
   * @param context where to pass it
   */
  public channelWritabilityChanged(context: HandlerContext): Outcome {
    context.fireChannelWritabilityChanged()
  }

  /**
   * Passes the event on
   * @param context where to pass it
   * @param event your own event object
   */
  public userEventTriggered(context: HandlerContext, event: unknown): Outcome {
    context.fireUserEventTriggered(event)
  }

  /**
   * Passes the error on, the tail logs it if nobody handles it
   * @param context where to pass it
   * @param error whatever was thrown
   */
  public exceptionCaught(context: HandlerContext, error: unknown): Outcome {
    context.fireExceptionCaught(error)
  }

  /**
   * Passes the message on untouched
   * @param context where to pass it
   * @param message what was written
   */
  public write(context: HandlerContext, message: O): void {
    context.write(message)
  }

  /**
   * Passes the flush on
   * @param context where to pass it
   */
  public flush(context: HandlerContext): void {
    context.flush()
  }

  /**
   * Passes the close on
   * @param context where to pass it
   */
  public close(context: HandlerContext): void {
    void context.close()
  }
}
