import type { HandlerContext } from '../../../context/slot/index.ts'
import type { OutboundHandler } from '../../../handler/contracts/outbound/index.ts'
import type { Sink } from '../sink/index.ts'

/**
 * The socket end of every pipeline
 * @class
 */
export class HeadHandler implements OutboundHandler {
  /**
   * Where messages and flushes go
   */
  private readonly sink: Sink

  /**
   * @param sink where messages and flushes go
   */
  public constructor(sink: Sink) {
    this.sink = sink
  }

  /**
   * Queues the message for the socket
   * @param _context unused
   * @param message what reached the head
   */
  public write(_context: HandlerContext, message: unknown): void {
    this.sink.write(message)
  }

  /**
   * Asks for queued bytes to go out
   */
  public flush(): void {
    this.sink.flush()
  }

  /**
   * Starts closing the connection
   */
  public close(): void {
    this.sink.close()
  }
}
