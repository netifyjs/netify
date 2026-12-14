import { Buffer } from 'node:buffer'
import type * as net from 'node:net'

import { ByteBuf } from '../../../../buffer/index.ts'
import type { Transport } from '../../../../channel/transport/index.ts'

/**
 * Adapts a Node net.Socket to Netify's Transport contract for HTTP and WebSocket channels
 * @class
 */
export class NodeChannelTransport implements Transport {
  /**
   * Underlying Node socket
   */
  private readonly raw: net.Socket

  /**
   * Whether the Node stream is under write backpressure
   */
  private backpressured: boolean

  /**
   * @param raw Node TCP or TLS socket
   */
  public constructor(raw: net.Socket) {
    this.raw = raw
    this.backpressured = false
  }

  /**
   * Peer IP address
   */
  public get remoteAddress(): string {
    return this.raw.remoteAddress ?? ''
  }

  /**
   * Peer port number
   */
  public get remotePort(): number {
    return this.raw.remotePort ?? 0
  }

  /**
   * Clears backpressure after Node emits drain
   */
  public markDrained(): void {
    this.backpressured = false
  }

  /**
   * Writes bytes to the underlying Node socket
   * @param bytes payload to transmit
   */
  public write(bytes: Uint8Array): number {
    if (this.raw.destroyed || !this.raw.writable) return -1

    const length = bytes.byteLength
    if (length === 0) return 0
    if (this.backpressured) return 0

    const copy = Buffer.allocUnsafe(length)
    copy.set(bytes, 0)
    const accepted = this.raw.write(copy)
    if (!accepted) this.backpressured = true

    return length
  }

  /**
   * Writes a byte range to the underlying Node socket
   * @param bytes source array
   * @param offset starting offset
   * @param length byte count
   */
  public writeRange(bytes: Uint8Array, offset: number, length: number): number {
    if (this.raw.destroyed || !this.raw.writable) return -1
    if (length <= 0) return 0
    if (this.backpressured) return 0

    const copy = Buffer.allocUnsafe(length)
    ByteBuf.copyBytes(bytes, offset, copy, 0, length)
    const accepted = this.raw.write(copy)
    if (!accepted) this.backpressured = true

    return length
  }

  /**
   * Writes owned bytes directly to the underlying Node socket without copying
   * @param bytes immutable payload to transmit
   */
  public writeOwned(bytes: Uint8Array): number {
    if (this.raw.destroyed || !this.raw.writable) return -1

    const length = bytes.byteLength
    if (length === 0) return 0
    if (this.backpressured) return 0

    const accepted = this.raw.write(bytes)
    if (!accepted) this.backpressured = true

    return length
  }

  /**
   * Half-closes the socket
   */
  public end(): void {
    this.raw.end()
  }

  /**
   * Pauses inbound data flow
   */
  public pause(): boolean {
    this.raw.pause()
    return true
  }

  /**
   * Resumes inbound data flow
   */
  public resume(): void {
    this.raw.resume()
  }
}
