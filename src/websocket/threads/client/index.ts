import type { OutboundLimits } from '../../../channel/outbound/index.ts'
import type { RuntimeWebSocket } from '../../../runtime/types/index.ts'
import { ThreadClient } from '../../../threads/client/index.ts'
import { ThreadKind } from '../../../threads/kind/index.ts'
import type { ThreadOutbox } from '../../../threads/outbox/index.ts'
import { WebSocketOutbound } from '../../outbound/writer/index.ts'
import type { TopicPublisher, WebSocketTopics } from '../../topics/index.ts'

/**
 * What each real socket carries
 */
export type WebSocketThreadState = {
  /**
   * Its id
   */
  readonly id: number

  /**
   * Server it connected to
   */
  readonly owner: TopicPublisher

  /**
   * The client, or null
   */
  client: WebSocketThreadClient | null
}

/**
 * A client's real WebSocket on a connection thread
 * @class
 */
export class WebSocketThreadClient extends ThreadClient<
  RuntimeWebSocket<WebSocketThreadState>
> {
  /**
   * Messages waiting for the socket
   */
  public readonly outbound: WebSocketOutbound

  /**
   * Server it connected to
   */
  public readonly owner: TopicPublisher

  /**
   * @param id its id
   * @param socket the socket
   * @param topics shared by every client on the thread
   * @param limits what may wait for it
   * @param outbox records for the main thread
   */
  public constructor(
    id: number,
    socket: RuntimeWebSocket<WebSocketThreadState>,
    topics: WebSocketTopics,
    limits: OutboundLimits,
    outbox: ThreadOutbox,
  ) {
    super(id, socket)

    this.owner = socket.data.owner
    this.outbound = new WebSocketOutbound(socket, topics, limits, {
      /**
       * Tells the main thread it backed up or caught up
       * @param writable which way it went
       */
      writability: (writable: boolean): void => {
        if (writable) outbox.signal(ThreadKind.ready, id)
        else outbox.count(ThreadKind.busy, id, this.stuck)
      },
      /**
       * Closes it over an overflow or a dead socket
       * @param error what went wrong
       */
      failed: (error: Error): void => {
        if (socket.readyState === 1) outbox.signal(ThreadKind.overflow, id)

        this.outbound.fail(error)
        this.abort()
      },
    })
  }

  /**
   * Bytes stuck on the way to the client
   */
  private get stuck(): number {
    return Math.max(
      1,
      this.outbound.pendingBytes + this.outbound.bufferedAmount,
    )
  }

  /**
   * Closes with an error status, or cuts it off if it's backed up
   */
  private abort(): void {
    if (this.socket.getBufferedAmount() > 0) this.socket.terminate()
    else this.socket.close(1011, '')
  }
}
