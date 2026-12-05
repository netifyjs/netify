import type { ServerWebSocket } from 'bun'

import { QueueFullError } from '../../channel/outbound/error/index.ts'
import type { Transport } from '../../channel/transport/index.ts'
import type { WebSocketChannel } from '../channel/index.ts'
import type { WebSocketOutbox } from '../outbox/index.ts'

/**
 * What each native WebSocket carries, the channel is filled in once it opens
 */
export type WebSocketState = {
  /**
   * The channel, null until open runs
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
}

/**
 * Sends raw bytes as binary messages on a native Bun WebSocket
 * @class
 */
export class WebSocketTransport implements Transport {
  /**
   * Each write is its own message, so writes are never glued together
   */
  public readonly datagram: boolean

  /**
   * Bun doesn't give the peer port for WebSockets
   */
  public readonly remotePort: number

  /**
   * The native socket
   */
  public readonly socket: ServerWebSocket<WebSocketState>

  /**
   * Queued sends and close, or null
   */
  private outbox: WebSocketOutbox | null

  /**
   * Wraps the socket
   * @param socket the native socket
   */
  public constructor(socket: ServerWebSocket<WebSocketState>) {
    this.datagram = true
    this.remotePort = 0
    this.socket = socket
    this.outbox = null
  }

  /**
   * Sends through an outbox
   * @param outbox where writes queue
   */
  public bind(outbox: WebSocketOutbox): void {
    this.outbox = outbox
  }

  /**
   * Peer IP
   */
  public get remoteAddress(): string {
    return this.socket.remoteAddress
  }

  /**
   * Sends one binary message through the outbox
   * @param bytes the message
   */
  public write(bytes: Uint8Array): number {
    const outbox = this.outbox
    if (outbox === null) {
      const status = this.socket.sendBinary(bytes)
      return status === 0 && bytes.length > 0 ? -1 : bytes.length
    }

    const result = outbox.sendBinary(bytes)
    if (result === 'full') throw new QueueFullError()

    return result === 'closed' ? -1 : bytes.length
  }

  /**
   * Closes with a normal status
   */
  public end(): void {
    if (this.outbox === null) this.socket.close(1000, '')
    else this.outbox.close(1000, '')
  }

  /**
   * Bun can't stop reading a WebSocket, so this does nothing
   */
  public pause(): void {
    return
  }

  /**
   * Nothing to undo
   */
  public resume(): void {
    return
  }
}
