import { Buffer } from 'node:buffer'
import type * as net from 'node:net'

import { RuntimeBytesHelper } from '../../../bytes/index.ts'
import type { RuntimeSocket } from '../../../types/index.ts'

/**
 * RuntimeSocket adapter backed by Node's net.Socket or tls.TLSSocket
 * @class
 */
export class NodeSocketAdapter<T> implements RuntimeSocket<T> {
  /**
   * Caller-owned state
   */
  public data: T

  /**
   * Writes retain passed buffers after returning
   */
  public readonly asyncWrite: boolean

  /**
   * Underlying Node socket
   */
  private readonly raw: net.Socket

  /**
   * Whether the stream signalled write backpressure
   */
  private backpressured: boolean

  /**
   * Whether the writable side of the socket is still open
   */
  private writableOpen: boolean

  /**
   * @param raw Node TCP, Unix or TLS socket
   */
  public constructor(raw: net.Socket) {
    this.raw = raw
    this.data = undefined as T
    this.asyncWrite = true
    this.backpressured = false
    this.writableOpen = !raw.destroyed && raw.writable

    if (this.writableOpen) {
      const markClosed = (): void => {
        this.writableOpen = false
      }
      raw.once('close', markClosed)
      raw.once('finish', markClosed)
      raw.once('error', markClosed)
    }
  }

  /**
   * Peer IP address, or empty for Unix sockets
   */
  public get remoteAddress(): string {
    return this.raw.remoteAddress ?? ''
  }

  /**
   * Peer port number, or 0 for Unix sockets
   */
  public get remotePort(): number {
    return this.raw.remotePort ?? 0
  }

  /**
   * Whether Node still holds back earlier writes
   */
  public get isBackpressured(): boolean {
    return this.backpressured
  }

  /**
   * Clears the backpressure flag once Node emits drain
   */
  public markDrained(): void {
    this.backpressured = false
  }

  /**
   * Writes bytes or a byte slice to the socket
   * @param bytes payload to transmit
   * @param offset starting byte index
   * @param length byte count to write
   */
  public write(bytes: Uint8Array, offset?: number, length?: number): number {
    if (!this.writableOpen) return -1
    if (this.backpressured) return 0

    if (offset === undefined && length === undefined) {
      const size = bytes.length
      if (size === 0) return 0

      const copy = Buffer.allocUnsafe(size)
      copy.set(bytes, 0)
      const accepted = this.raw.write(copy)
      if (!accepted) this.backpressured = true

      return size
    }

    const start = Math.max(0, offset ?? 0)
    const requested = length ?? bytes.length - start
    if (requested <= 0) return 0

    const end = Math.min(bytes.length, start + requested)
    const count = end - start
    if (count <= 0) return 0

    const copy = Buffer.allocUnsafe(count)
    RuntimeBytesHelper.copyBytes(bytes, start, copy, 0, count)
    const accepted = this.raw.write(copy)
    if (!accepted) this.backpressured = true

    return count
  }

  /**
   * Writes owned bytes directly to the socket without copying
   * @param bytes immutable payload to transmit
   */
  public writeOwned(bytes: Uint8Array): number {
    if (!this.writableOpen) return -1

    const length = bytes.length
    if (length === 0) return 0
    if (this.backpressured) return 0

    const accepted = this.raw.write(bytes)
    if (!accepted) this.backpressured = true

    return length
  }

  /**
   * Buffers subsequent writes into one syscall batch
   */
  public cork(): void {
    this.raw.cork()
  }

  /**
   * Flushes a buffered batch of writes
   */
  public uncork(): void {
    this.raw.uncork()
  }

  /**
   * Half-closes the writable side of the socket
   */
  public end(): void {
    this.writableOpen = false
    this.raw.end()
  }

  /**
   * Immediately destroys the socket
   */
  public terminate(): void {
    this.writableOpen = false
    this.raw.destroy()
  }

  /**
   * Pauses inbound reads
   */
  public pause(): void {
    this.raw.pause()
  }

  /**
   * Resumes inbound reads
   */
  public resume(): void {
    this.raw.resume()
  }

  /**
   * Toggles TCP_NODELAY
   * @param enabled true to disable Nagle coalescing
   */
  public setNoDelay(enabled: boolean): void {
    this.raw.setNoDelay(enabled)
  }

  /**
   * Toggles TCP keep-alive probes
   * @param enabled true to enable probes
   */
  public setKeepAlive(enabled: boolean): void {
    this.raw.setKeepAlive(enabled)
  }

  /**
   * Sets the socket inactivity timeout in seconds
   * @param seconds idle limit, 0 to disable
   */
  public timeout(seconds: number): void {
    this.raw.setTimeout(seconds * 1000)
  }
}
