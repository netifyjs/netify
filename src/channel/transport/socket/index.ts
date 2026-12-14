import type { RuntimeSocket } from '../../../runtime/types/index.ts'
import type { Transport } from '../index.ts'

/**
 * A TCP or Unix socket under a channel
 * @class
 */
export class SocketTransport implements Transport {
  /**
   * Underlying runtime socket
   */
  private readonly socket: RuntimeSocket<unknown>

  /**
   * @param socket runtime stream socket
   */
  public constructor(socket: RuntimeSocket<unknown>) {
    this.socket = socket
  }

  /**
   * Peer IP, or empty for Unix sockets
   */
  public get remoteAddress(): string {
    return this.socket.remoteAddress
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
    return this.socket.writeRange(bytes, offset, length)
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
