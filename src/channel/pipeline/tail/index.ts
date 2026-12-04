import type { InboundHandler } from '../../handler/index.ts'
import type { Logger } from '../../../logger/index.ts'
import type { HandlerContext } from '../../context/index.ts'

/**
 * Last stop for inbound events that nobody else dealt with
 * @class
 */
export class TailHandler implements InboundHandler {
  /**
   * Where unhandled errors and dropped messages get logged
   */
  private readonly logger: Logger

  /**
   * System error codes of a connection the other end dropped
   */
  private static readonly resets: ReadonlySet<string> = new Set<string>([
    'ECONNRESET',
    'EPIPE',
  ])

  /**
   * Usually given the pipeline's own logger
   * @param logger where leftovers get reported
   */
  public constructor(logger: Logger) {
    this.logger = logger
  }

  /**
   * Drops the message with a debug line
   * @param context used for the channel id in the log
   */
  public channelRead(context: HandlerContext): void {
    this.logger.debug(
      { channel: context.channel.id },
      'Inbound message was discarded',
    )
  }

  /**
   * Whether an error is the other end dropping the connection
   * @param error whatever was thrown
   */
  private static reset(error: unknown): boolean {
    if (!(error instanceof Error) || !('code' in error)) return false

    return typeof error.code === 'string' && TailHandler.resets.has(error.code)
  }

  /**
   * Closes a reset connection and warns about any other unhandled error
   * @param context used for the channel and its id in the log
   * @param error whatever was thrown
   */
  public exceptionCaught(
    context: HandlerContext,
    error: unknown,
  ): void | Promise<void> {
    if (TailHandler.reset(error)) {
      this.logger.debug({ channel: context.channel.id }, 'Connection was reset')

      return context.close()
    }

    this.logger.warn(
      { err: error, channel: context.channel.id },
      'Error was not handled',
    )
  }
}
