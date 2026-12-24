import type { RuntimeSocket } from '../../../runtime/types/index.ts'
import type { Transport } from '../contract/index.ts'

/**
 * Runtime socket guaranteed to expose writeOwned
 */
type OwnedSocket = RuntimeSocket<unknown> & {
  /**
   * Writes owned bytes directly without copying, or -1 if closed
   * @param bytes immutable payload to send
   */
  writeOwned(bytes: Uint8Array): number
}

/**
 * A TCP or Unix socket under a channel
 * @class
 */
export class SocketTransport implements Transport {
  /**
   * Whether writes retain passed buffers after returning
   */
  public readonly asyncWrite?: boolean

  /**
   * Buffers subsequent writes into one syscall batch
   */
  public readonly cork?: () => void

  /**
   * Flushes a buffered batch of writes
   */
  public readonly uncork?: () => void

  /**
   * Underlying runtime socket
   */
  private readonly socket: RuntimeSocket<unknown>

  /**
   * Whether the underlying socket exposes writeOwned
   */
  private readonly hasWriteOwned: boolean

  /**
   * @param socket runtime stream socket
   */
  public constructor(socket: RuntimeSocket<unknown>) {
    this.socket = socket
    this.hasWriteOwned = socket.writeOwned !== undefined
    if (socket.asyncWrite === true) this.asyncWrite = true
    if (socket.cork !== undefined && socket.uncork !== undefined) {
      this.cork = (): void => {
        this.socket.cork?.()
      }
      this.uncork = (): void => {
        this.socket.uncork?.()
      }
    }
  }

  /**
   * Peer IP, or empty for Unix sockets
   */
  public get remoteAddress(): string {
    const address = this.socket.remoteAddress
    return typeof address === 'string' ? address : ''
  }

  /**
   * Peer port, or 0 once Bun forgot it
   */
  public get remotePort(): number {
    const port: unknown = this.socket.remotePort
    return typeof port === 'number' ? port : 0
  }

  /**
   * Thread that holds the socket, if it isn't this one
   */
  public get thread(): number | undefined {
    return this.socket.thread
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
    if (this.hasWriteOwned) {
      return (this.socket as OwnedSocket).writeOwned(bytes)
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
