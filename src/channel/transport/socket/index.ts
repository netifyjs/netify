import type { Transport } from '../index.ts'
import type { Socket } from 'bun'

/**
 * A Bun TCP or unix socket under a channel
 * @class
 */
export class SocketTransport implements Transport {
  /**
   * The Bun socket
   */
  private readonly socket: Socket<unknown>

  /**
   * @param socket the Bun socket
   */
  public constructor(socket: Socket<unknown>) {
    this.socket = socket
  }

  /**
   * Peer IP, or empty for Unix sockets
   */
  public get remoteAddress(): string {
    const address: unknown = this.socket.remoteAddress
    return typeof address === 'string' ? address : ''
  }

  /**
   * Peer port
   */
  public get remotePort(): number {
    return this.socket.remotePort
  }

  /**
   * Hands bytes to the socket
   * @param bytes what to send
   */
  public write(bytes: Uint8Array): number {
    return this.socket.write(bytes)
  }

  /**
   * Hands part of an array to the socket
   * @param bytes the array
   * @param offset where to start
   * @param length how many bytes
   */
  public writeRange(bytes: Uint8Array, offset: number, length: number): number {
    return this.socket.write(bytes, offset, length)
  }

  /**
   * Half-closes the socket
   */
  public end(): void {
    this.socket.end()
  }

  /**
   * Stops reading, the kernel holds back the peer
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
