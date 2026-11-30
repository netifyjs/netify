import type { HandlerContext } from '../../context/index.ts'
import type { OutboundHandler } from '../index.ts'

/**
 * Base for outbound handlers, passes everything on until you override it
 * @class
 */
export class OutboundHandlerAdapter<O = unknown> implements OutboundHandler<O> {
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
