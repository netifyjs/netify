import type { Transport } from '../../channel/transport/index.ts'
import type { RuntimeWebSocket } from '../../runtime/types/index.ts'
import type { WebSocketOutbound } from '../outbound/index.ts'
import type { WebSocketTopics } from '../topics/index.ts'
import type { WebSocketChannel } from '../channel/index.ts'

/**
 * What each native WebSocket carries, the channel is filled in once it opens
 */
export type WebSocketState = {
  /**
   * The channel, or null
   */
  channel: WebSocketChannel | null

  /**
   * Path and query the client asked for
   */
  readonly uri: string

  /**
   * Request headers from the upgrade
   */
  readonly headers: Headers

  /**
   * Subprotocol the 101 response named, or null
   */
  readonly subprotocol: string | null

  /**
   * Whatever the upgrade hook attached, or null
   */
  readonly data: unknown

  /**
   * Peer IP the connection limits counted
   */
  readonly address: string
}

/**
 * A runtime WebSocket under a channel
 * @class
 */
export class WebSocketTransport implements Transport {
  /**
   * WebSockets do not expose the peer port
   */
  public readonly remotePort: number

  /**
   * Underlying runtime WebSocket
   */
  public readonly socket: RuntimeWebSocket<WebSocketState>

  /**
   * Topic bookkeeping shared across the server
   */
  public readonly topics: WebSocketTopics

  /**
   * Outbound side built for it, or null
   */
  private side: WebSocketOutbound | null

  /**
   * @param socket underlying runtime WebSocket
   * @param topics shared by every channel on the server
   */
  public constructor(
    socket: RuntimeWebSocket<WebSocketState>,
    topics: WebSocketTopics,
  ) {
    this.remotePort = 0
    this.socket = socket
    this.topics = topics
    this.side = null
  }

  /**
   * Peer IP
   */
  public get remoteAddress(): string {
    return this.socket.data.address
  }

  /**
   * Thread that holds the socket, if it isn't this one
   */
  public get thread(): number | undefined {
    return this.socket.thread
  }

  /**
   * Outbound side built for it, or null
   */
  public get outbound(): WebSocketOutbound | null {
    return this.side
  }

  /**
   * Remembers the outbound side the channel built
   * @param outbound the channel's outbound side
   */
  public attach(outbound: WebSocketOutbound): void {
    this.side = outbound
  }

  /**
   * Sends bytes as one binary message, -1 once the socket is gone
   * @param bytes the message
   */
  public write(bytes: Uint8Array): number {
    const status = this.socket.sendBinary(bytes)
    if (status === 0 && this.socket.readyState !== 1) return -1

    return status === 0 && bytes.length > 0 ? 0 : bytes.length
  }

  /**
   * Closes with a normal status, or cuts the socket if messages are still stuck
   */
  public end(): void {
    if ((this.side?.pendingBytes ?? 0) > 0) {
      this.socket.terminate()
      return
    }

    this.socket.close(1000, '')
  }

  /**
   * Closes with an error status, or cuts a socket that's backed up
   */
  public abort(): void {
    if (this.socket.getBufferedAmount() > 0) {
      this.socket.terminate()
      return
    }

    this.socket.close(1011, '')
  }

  /**
   * Stops reading for backpressure
   */
  public pause(): boolean {
    this.socket.pause()
    return true
  }

  /**
   * Reads again
   */
  public resume(): void {
    this.socket.resume()
  }
}
