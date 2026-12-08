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
   * Writes a Connection header that differs from the default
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
   * Content-Length as a number, or null
   */
  public contentLength(): number | null {
    const raw = this.headers.get('content-length')
    if (raw === null) return null

    const trimmed = raw.trim()
    if (/^\d+$/.test(trimmed)) {
      const length = Number(trimmed)
      return Number.isSafeInteger(length) ? length : null
    }

    if (!trimmed.includes(',')) return null

    let agreed: number | null = null
    for (const part of trimmed.split(',')) {
      const text = part.trim()
      if (!/^\d+$/.test(text)) return null

      const value = Number(text)
      if (!Number.isSafeInteger(value)) return null
      if (agreed === null) agreed = value
      else if (agreed !== value) return null
    }

    return agreed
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
   * Whether chunked is the last transfer coding
   */
  public isChunked(): boolean {
    return this.headers.tokens('transfer-encoding').at(-1) === 'chunked'
  }
}
