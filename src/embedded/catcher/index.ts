import { ByteBuf } from '../../buffer/bytes/index.ts'
import type { HandlerContext } from '../../channel/context/slot/index.ts'
import { InboundHandlerAdapter } from '../../channel/handler/inbound/index.ts'

/**
 * Sits last in an embedded pipeline and keeps what reaches it
 * @class
 */
export class EmbeddedCatcher extends InboundHandlerAdapter {
  /**
   * Messages that came out of the pipeline
   */
  public readonly messages: unknown[]

  /**
   * User events that came out of the pipeline
   */
  public readonly events: unknown[]

  /**
   * Errors no handler dealt with
   */
  public readonly errors: unknown[]

  /**
   * Starts with nothing caught
   */
  public constructor() {
    super()

    this.messages = []
    this.events = []
    this.errors = []
  }

  /**
   * Keeps the message, with pooled frames copied
   * @param context unused
   * @param message what came out
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    this.messages.push(
      message instanceof ByteBuf && message.pooled ? message.copy() : message,
    )
  }

  /**
   * Keeps the event and passes it on
   * @param context the channel
   * @param event what fired
   */
  public override userEventTriggered(
    context: HandlerContext,
    event: unknown,
  ): void {
    this.events.push(event)
    context.fireUserEventTriggered(event)
  }

  /**
   * Keeps the error and passes it on, closing the channel like a real one
   * @param context the channel
   * @param error what went wrong
   */
  public override exceptionCaught(
    context: HandlerContext,
    error: unknown,
  ): void {
    this.errors.push(error)
    context.fireExceptionCaught(error)
  }
}
