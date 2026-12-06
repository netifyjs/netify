import type { HandlerContext } from '../../context/index.ts'
import type { OutboundHandler } from '../../handler/index.ts'

/**
 * Where the head hands what reaches it
 */
export type Sink = {
  /**
   * Queues a message for the socket
   * @param message bytes or something the outbound side knows
   */
  write(message: unknown): void

  /**
   * Asks for what was queued to go out
   */
  flush(): void

  /**
   * Starts closing the connection
   */
  close(): void
}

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
