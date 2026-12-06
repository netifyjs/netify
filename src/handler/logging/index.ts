import { DuplexHandlerAdapter } from '../../channel/handler/duplex/index.ts'
import { ByteBuf } from '../../buffer/index.ts'
import type { HandlerContext } from '../../channel/context/index.ts'
import type { LogFields, Logger } from '../../logger/index.ts'

/**
 * Drop it anywhere in a pipeline to see what's going past at debug level
 * @class
 */
export class LoggingHandler extends DuplexHandlerAdapter {
  /**
   * Strings get cut to this many characters in the log
   */
  private static readonly preview: number = 64

  /**
   * Its own logger, or null for the pipeline's
   */
  private readonly logger: Logger | null

  /**
   * Leave the logger out to use whatever the pipeline has
   * @param logger somewhere else to send the lines, or null
   */
  public constructor(logger: Logger | null = null) {
    super()

    this.logger = logger
  }

  /**
   * Short summary like ByteBuf(12) so big payloads don't flood the log
   * @param message anything passing through
   */
  private static describe(message: unknown): string {
    if (message instanceof ByteBuf) {
      return `ByteBuf(${String(message.readableBytes)})`
    }

    if (message instanceof Uint8Array) {
      return `Uint8Array(${String(message.length)})`
    }

    if (typeof message === 'string') {
      return JSON.stringify(message.slice(0, LoggingHandler.preview))
    }

    if (typeof message === 'object' && message !== null) {
      return LoggingHandler.className(message)
    }

    return typeof message
  }

  /**
   * Class name of a message
   * @param message whatever's passing through
   */
  private static className(message: object): string {
    const prototype: unknown = Object.getPrototypeOf(message)
    if (typeof prototype !== 'object' || prototype === null) return 'Object'

    const type: unknown = Reflect.get(prototype, 'constructor')
    return typeof type === 'function' && type.name !== '' ? type.name : 'Object'
  }

  /**
   * Logs it, then carries on
   * @param context where the event carries on
   */
  public override channelActive(context: HandlerContext): void {
    this.log(context, {}, 'Channel became active')
    context.fireChannelActive()
  }

  /**
   * Logs it, then carries on
   * @param context where the event carries on
   */
  public override channelInactive(context: HandlerContext): void {
    this.log(context, {}, 'Channel became inactive')
    context.fireChannelInactive()
  }

  /**
   * Logs a summary of the message, not the whole thing
   * @param context where the read carries on
   * @param message whatever came in
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    this.log(
      context,
      { message: LoggingHandler.describe(message) },
      'Message was read',
    )
    context.fireChannelRead(message)
  }

  /**
   * Logs it, then carries on
   * @param context where the event carries on
   */
  public override channelReadComplete(context: HandlerContext): void {
    this.log(context, {}, 'Read batch completed')
    context.fireChannelReadComplete()
  }

  /**
   * Includes the new writable state in the log line
   * @param context where the event carries on
   */
  public override channelWritabilityChanged(context: HandlerContext): void {
    this.log(
      context,
      { writable: context.channel.isWritable },
      'Writability changed',
    )
    context.fireChannelWritabilityChanged()
  }

  /**
   * Logs what kind of event it was
   * @param context where the event carries on
   * @param event anything fired with fireUserEventTriggered
   */
  public override userEventTriggered(
    context: HandlerContext,
    event: unknown,
  ): void {
    this.log(
      context,
      { event: LoggingHandler.describe(event) },
      'User event fired',
    )
    context.fireUserEventTriggered(event)
  }

  /**
   * Logs at debug, then passes the error on so it still gets handled
   * @param context where the error carries on
   * @param error whatever was thrown
   */
  public override exceptionCaught(
    context: HandlerContext,
    error: unknown,
  ): void {
    this.log(context, { err: error }, 'Error was caught')
    context.fireExceptionCaught(error)
  }

  /**
   * Logs a summary of what's going out
   * @param context where the write carries on
   * @param message what's being sent
   */
  public override write(context: HandlerContext, message: unknown): void {
    this.log(
      context,
      { message: LoggingHandler.describe(message) },
      'Message was written',
    )
    context.write(message)
  }

  /**
   * Logs it, then carries on
   * @param context where the flush carries on
   */
  public override flush(context: HandlerContext): void {
    this.log(context, {}, 'Channel was flushed')
    context.flush()
  }

  /**
   * Logs it, then carries on
   * @param context where the close carries on
   */
  public override close(context: HandlerContext): void {
    this.log(context, {}, 'Channel is closing')
    void context.close()
  }

  /**
   * Every line gets the channel id so you can follow one connection
   * @param context used for the channel id and fallback logger
   * @param fields extra details for this line
   * @param message the log text
   */
  private log(
    context: HandlerContext,
    fields: LogFields,
    message: string,
  ): void {
    const logger = this.logger ?? context.pipeline.logger

    logger.debug({ channel: context.channel.id, ...fields }, message)
  }
}
