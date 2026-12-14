import type { HandlerContext } from '../../context/slot/index.ts'
import type { OutboundHandler } from '../contracts/outbound/index.ts'

/**
 * Base for outbound handlers that pass everything on by default
 * @class
 */
export class OutboundHandlerAdapter<O = unknown> implements OutboundHandler<O> {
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
