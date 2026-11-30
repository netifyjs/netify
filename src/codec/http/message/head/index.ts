import type { HttpVersion } from '../../version/index.ts'
import type { HttpHeaders } from '../../headers/index.ts'

/**
 * Start line and headers shared by requests and responses
 * @class
 */
export abstract class HttpMessage {
  /**
   * HTTP version on the start line
   */
  public version: HttpVersion

  /**
   * Headers in the order they arrived
   */
  public readonly headers: HttpHeaders

  /**
   * Sets the shared parts of a request or response
   * @param version HTTP version
   * @param headers starting headers
   */
  protected constructor(version: HttpVersion, headers: HttpHeaders) {
    this.version = version
    this.headers = headers
  }

  /**
   * Works out keep alive from Connection and the version default
   */
  public isKeepAlive(): boolean {
    if (this.headers.hasToken('connection', 'close')) return false
    if (this.version.keepAliveDefault) return true

    return this.headers.hasToken('connection', 'keep-alive')
  }

  /**
   * Writes a Connection header only when it differs from the default
   * @param keepAlive true to keep the connection open
   */
  public setKeepAlive(keepAlive: boolean): this {
    if (keepAlive === this.version.keepAliveDefault) {
      this.headers.remove('connection')
      return this
    }

    this.headers.set('Connection', keepAlive ? 'keep-alive' : 'close')
    return this
  }

  /**
   * Content-Length as a number, or null when missing or malformed
   */
  public contentLength(): number | null {
    const value = this.headers.get('content-length')?.trim() ?? ''
    if (!/^\d+$/.test(value)) return null

    const length = Number(value)
    return Number.isSafeInteger(length) ? length : null
  }

  /**
   * Replaces Content-Length
   * @param length body size in bytes
   */
  public setContentLength(length: number): this {
    this.headers.set('Content-Length', length)
    return this
  }

  /**
   * True when chunked is the last transfer coding
   */
  public isChunked(): boolean {
    return this.headers.tokens('transfer-encoding').at(-1) === 'chunked'
  }
}
