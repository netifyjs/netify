import type { Channel } from '../../../connection/index.ts'
import type { HandlerContext } from '../../../context/slot/index.ts'
import type { OutboundHandler } from '../../../handler/contracts/outbound/index.ts'

/**
 * The socket end of every pipeline
 * @class
 */
export class HeadHandler implements OutboundHandler {
  /**
   * Connection it sits at the end of
   */
  private readonly channel: Channel

  /**
   * Starts closing the connection
   */
  private readonly hangUp: () => void

  /**
   * @param channel connection it sits at the end of
   * @param hangUp starts closing the connection
   */
  public constructor(channel: Channel, hangUp: () => void) {
    this.channel = channel
    this.hangUp = hangUp
  }

  /**
   * Queues the message for the socket
   * @param _context unused
   * @param message what reached the head
   */
  public write(_context: HandlerContext, message: unknown): void {
    this.channel.queueOutbound(message)
  }

  /**
   * Asks for queued bytes to go out
   */
  public flush(): void {
    this.channel.flushDirect()
  }

  /**
   * Starts closing the connection
   */
  public close(): void {
    this.hangUp()
  }
}
