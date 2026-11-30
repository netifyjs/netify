import type { Transport } from '../index.ts'
import type { Socket } from 'bun'

/**
 * Thin wrapper that lets a Bun TCP or Unix socket act as a transport
 * @class
 */
export class SocketTransport implements Transport {
  /**
   * Always false, streams have no packet boundaries
   */
  public readonly datagram: boolean

  /**
   * The Bun socket everything is delegated to
   */
  private readonly socket: Socket<unknown>

  /**
   * Wraps a socket Bun has already opened
   * @param socket from Bun's open or connect callback
   */
  public constructor(socket: Socket<unknown>) {
    this.socket = socket
    this.datagram = false
  }

  /**
   * Straight from Bun, read on every access
   */
  public get remoteAddress(): string {
    return this.socket.remoteAddress
  }

  /**
   * Straight from Bun, read on every access
   */
  public get remotePort(): number {
    return this.socket.remotePort
  }

  /**
   * Bun may take only part of it, the return value says how much
   * @param bytes what to send
   */
  public write(bytes: Uint8Array): number {
    return this.socket.write(bytes)
  }

  /**
   * Sends part of an array, Bun takes the offset and length as they are
   * @param bytes the array
   * @param offset where to start
   * @param length how many bytes
   */
  public writeRange(bytes: Uint8Array, offset: number, length: number): number {
    return this.socket.write(bytes, offset, length)
  }

  /**
   * Asks Bun to close the socket
   */
  public end(): void {
    this.socket.end()
  }

  /**
   * Stops Bun delivering data until resume
   */
  public pause(): void {
    this.socket.pause()
  }

  /**
   * Lets data flow again after a pause
   */
  public resume(): void {
    this.socket.resume()
  }
}
