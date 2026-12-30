import { DecoderError } from '../../../error/index.ts'
import type { Logger } from '../../../logger/index.ts'
import type { HandlerContext } from '../../context/slot/index.ts'
import { News } from '../../../news/index.ts'
import type { InboundHandler } from '../../handler/contracts/inbound/index.ts'

/**
 * The app end of every pipeline, where unhandled things end up
 * @class
 */
export class TailHandler implements InboundHandler {
  /**
   * Error codes that mean the peer went away
   */
  private static readonly resets: ReadonlySet<string> = new Set<string>([
    'ECONNRESET',
    'EPIPE',
  ])

  /**
   * Where it logs
   */
  private readonly logger: Logger

  /**
   * Whether a bad frame was logged already
   */
  private garbled: boolean

  /**
   * @param logger where it logs
   */
  public constructor(logger: Logger) {
    this.logger = logger
    this.garbled = false
  }

  /**
   * Notes a message nobody read
   * @param context the tail's slot
   */
  public channelRead(context: HandlerContext): void {
    this.logger.debug(
      { channel: context.channel.id },
      'Inbound message was discarded',
    )
  }

  /**
   * Logs an error nobody handled and drops a reset connection
   * @param context the tail's slot
   * @param error whatever was thrown
   */
  public exceptionCaught(context: HandlerContext, error: unknown): void {
    if (TailHandler.reset(error)) {
      this.logger.debug({ channel: context.channel.id }, 'Connection was reset')
      context.channel.lost()
      return
    }

    News.shared.fault(context.channel, error)

    if (error instanceof DecoderError) {
      this.undecodable(context, error)
      return
    }

    this.logger.warn(
      { err: error, channel: context.channel.id },
      'Error was not handled',
    )
  }

  /**
   * Closes a channel that sent bytes nobody could decode, logging the first
   * @param context the tail's slot
   * @param error what the decoder threw
   */
  private undecodable(context: HandlerContext, error: DecoderError): void {
    if (!this.garbled) {
      this.garbled = true
      this.logger.debug(
        { err: error, channel: context.channel.id },
        'Inbound bytes were not decoded',
      )
    }

    void context.channel.close()
  }

  /**
   * Whether an error means the peer went away
   * @param error whatever was thrown
   */
  private static reset(error: unknown): boolean {
    if (!(error instanceof Error) || !('code' in error)) return false

    return typeof error.code === 'string' && TailHandler.resets.has(error.code)
  }
}
