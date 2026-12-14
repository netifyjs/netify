import type { RuntimeSocket } from '../../../runtime/types/index.ts'
import type { Transport } from '../contract/index.ts'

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
    const address = this.socket.remoteAddress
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
   * Hands owned immutable bytes directly to the socket
   * @param bytes immutable array to send
   */
  public writeOwned(bytes: Uint8Array): number {
    if (this.socket.writeOwned !== undefined) {
      return this.socket.writeOwned(bytes)
    }

    return this.socket.write(bytes)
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
