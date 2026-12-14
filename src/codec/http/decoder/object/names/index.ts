import { RuntimeBytesHelper } from '../../../../../runtime/bytes/index.ts'
import type { RuntimeBytes } from '../../../../../runtime/types/index.ts'

/**
 * Matches common HTTP header names and ASCII runs straight from raw bytes
 * @class
 */
export class HttpHeaderNames {
  /**
   * Shared header name matcher instance
   */
  public static readonly shared: HttpHeaderNames = new HttpHeaderNames()

  /**
   * Host header pair
   */
  private static readonly host: readonly [string, string] = ['Host', 'host']

  /**
   * Date header pair
   */
  private static readonly date: readonly [string, string] = ['Date', 'date']

  /**
   * Vary header pair
   */
  private static readonly vary: readonly [string, string] = ['Vary', 'vary']

  /**
   * ETag header pair
   */
  private static readonly etag: readonly [string, string] = ['ETag', 'etag']

  /**
   * Accept header pair
   */
  private static readonly accept: readonly [string, string] = [
    'Accept',
    'accept',
  ]

  /**
   * Cookie header pair
   */
  private static readonly cookie: readonly [string, string] = [
    'Cookie',
    'cookie',
  ]

  /**
   * Origin header pair
   */
  private static readonly origin: readonly [string, string] = [
    'Origin',
    'origin',
  ]

  /**
   * Server header pair
   */
  private static readonly server: readonly [string, string] = [
    'Server',
    'server',
  ]

  /**
   * Connection header pair
   */
  private static readonly connection: readonly [string, string] = [
    'Connection',
    'connection',
  ]

  /**
   * User-Agent header pair
   */
  private static readonly userAgent: readonly [string, string] = [
    'User-Agent',
    'user-agent',
  ]

  /**
   * Content-Type header pair
   */
  private static readonly contentType: readonly [string, string] = [
    'Content-Type',
    'content-type',
  ]

  /**
   * Authorization header pair
   */
  private static readonly authorization: readonly [string, string] = [
    'Authorization',
    'authorization',
  ]

  /**
   * Cache-Control header pair
   */
  private static readonly cacheControl: readonly [string, string] = [
    'Cache-Control',
    'cache-control',
  ]

  /**
   * Content-Length header pair
   */
  private static readonly contentLength: readonly [string, string] = [
    'Content-Length',
    'content-length',
  ]

  /**
   * Accept-Encoding header pair
   */
  private static readonly acceptEncoding: readonly [string, string] = [
    'Accept-Encoding',
    'accept-encoding',
  ]

  /**
   * Content-Encoding header pair
   */
  private static readonly contentEncoding: readonly [string, string] = [
    'Content-Encoding',
    'content-encoding',
  ]

  /**
   * Transfer-Encoding header pair
   */
  private static readonly transferEncoding: readonly [string, string] = [
    'Transfer-Encoding',
    'transfer-encoding',
  ]

  /**
   * Runtime byte helpers for zero-copy ASCII slicing
   */
  private readonly bytes: RuntimeBytes

  /**
   * Creates a header name matcher backed by the given byte helper
   * @param bytes byte slicing helper
   */
  public constructor(bytes: RuntimeBytes = RuntimeBytesHelper.shared) {
    this.bytes = bytes
  }

  /**
   * Finds the first LF byte within a bounded range, or -1
   * @param bytes backing array
   * @param start first index to inspect
   * @param bound index to stop before
   * @param limit readable end in bytes
   */
  public findLf(
    bytes: Uint8Array,
    start: number,
    bound: number,
    limit: number,
  ): number {
    if (bytes.length - limit <= bound - start) {
      const found = bytes.indexOf(0x0a, start)
      return found !== -1 && found < bound ? found : -1
    }

    for (let index = start; index < bound; index++) {
      if (bytes[index] === 0x0a) return index
    }

    return -1
  }

  /**
   * Checks whether raw bytes match an ASCII string starting at start
   * @param bytes backing array
   * @param start first byte to compare
   * @param text expected ASCII characters
   */
  public matchesAscii(bytes: Uint8Array, start: number, text: string): boolean {
    for (let index = 0; index < text.length; index++) {
      if (bytes[start + index] !== text.charCodeAt(index)) return false
    }

    return true
  }

  /**
   * Matches a common title-case header name without allocating strings, or null
   * @param bytes backing array
   * @param start first byte of the name
   * @param length byte count of the name
   * @param firstByte byte at start
   */
  public matchUpper(
    bytes: Uint8Array,
    start: number,
    length: number,
    firstByte: number,
  ): readonly [string, string] | null {
    switch (length) {
      case 4:
        if (firstByte === 0x48 && this.matchesAscii(bytes, start + 1, 'ost')) {
          return HttpHeaderNames.host
        }

        if (firstByte === 0x44 && this.matchesAscii(bytes, start + 1, 'ate')) {
          return HttpHeaderNames.date
        }

        if (firstByte === 0x56 && this.matchesAscii(bytes, start + 1, 'ary')) {
          return HttpHeaderNames.vary
        }

        if (firstByte === 0x45 && this.matchesAscii(bytes, start + 1, 'Tag')) {
          return HttpHeaderNames.etag
        }

        return null
      case 6:
        if (
          firstByte === 0x41 &&
          this.matchesAscii(bytes, start + 1, 'ccept')
        ) {
          return HttpHeaderNames.accept
        }

        if (
          firstByte === 0x43 &&
          this.matchesAscii(bytes, start + 1, 'ookie')
        ) {
          return HttpHeaderNames.cookie
        }

        if (
          firstByte === 0x4f &&
          this.matchesAscii(bytes, start + 1, 'rigin')
        ) {
          return HttpHeaderNames.origin
        }

        if (
          firstByte === 0x53 &&
          this.matchesAscii(bytes, start + 1, 'erver')
        ) {
          return HttpHeaderNames.server
        }

        return null
      case 10:
        if (
          firstByte === 0x43 &&
          this.matchesAscii(bytes, start + 1, 'onnection')
        ) {
          return HttpHeaderNames.connection
        }

        if (
          firstByte === 0x55 &&
          this.matchesAscii(bytes, start + 1, 'ser-Agent')
        ) {
          return HttpHeaderNames.userAgent
        }

        return null
      case 12:
        if (
          firstByte === 0x43 &&
          this.matchesAscii(bytes, start + 1, 'ontent-Type')
        ) {
          return HttpHeaderNames.contentType
        }

        return null
      case 13:
        if (
          firstByte === 0x41 &&
          this.matchesAscii(bytes, start + 1, 'uthorization')
        ) {
          return HttpHeaderNames.authorization
        }

        if (
          firstByte === 0x43 &&
          this.matchesAscii(bytes, start + 1, 'ache-Control')
        ) {
          return HttpHeaderNames.cacheControl
        }

        return null
      case 14:
        if (
          firstByte === 0x43 &&
          this.matchesAscii(bytes, start + 1, 'ontent-Length')
        ) {
          return HttpHeaderNames.contentLength
        }

        return null
      case 15:
        if (
          firstByte === 0x41 &&
          this.matchesAscii(bytes, start + 1, 'ccept-Encoding')
        ) {
          return HttpHeaderNames.acceptEncoding
        }

        return null
      case 16:
        if (
          firstByte === 0x43 &&
          this.matchesAscii(bytes, start + 1, 'ontent-Encoding')
        ) {
          return HttpHeaderNames.contentEncoding
        }

        return null
      case 17:
        if (
          firstByte === 0x54 &&
          this.matchesAscii(bytes, start + 1, 'ransfer-Encoding')
        ) {
          return HttpHeaderNames.transferEncoding
        }

        return null
      default:
        return null
    }
  }

  /**
   * Matches a common lowercase header name or decodes it from bytes
   * @param bytes backing array
   * @param start first byte of the name
   * @param end index just past the name
   * @param firstByte byte at start
   */
  public matchLower(
    bytes: Uint8Array,
    start: number,
    end: number,
    firstByte: number,
  ): string {
    switch (end - start) {
      case 4:
        if (firstByte === 0x68 && this.matchesAscii(bytes, start + 1, 'ost')) {
          return 'host'
        }

        if (firstByte === 0x64 && this.matchesAscii(bytes, start + 1, 'ate')) {
          return 'date'
        }

        if (firstByte === 0x76 && this.matchesAscii(bytes, start + 1, 'ary')) {
          return 'vary'
        }

        if (firstByte === 0x65 && this.matchesAscii(bytes, start + 1, 'tag')) {
          return 'etag'
        }

        return this.bytes.latin1Slice(bytes, start, end)
      case 6:
        if (
          firstByte === 0x61 &&
          this.matchesAscii(bytes, start + 1, 'ccept')
        ) {
          return 'accept'
        }

        if (
          firstByte === 0x63 &&
          this.matchesAscii(bytes, start + 1, 'ookie')
        ) {
          return 'cookie'
        }

        if (
          firstByte === 0x6f &&
          this.matchesAscii(bytes, start + 1, 'rigin')
        ) {
          return 'origin'
        }

        if (
          firstByte === 0x73 &&
          this.matchesAscii(bytes, start + 1, 'erver')
        ) {
          return 'server'
        }

        return this.bytes.latin1Slice(bytes, start, end)
      case 10:
        if (
          firstByte === 0x63 &&
          this.matchesAscii(bytes, start + 1, 'onnection')
        ) {
          return 'connection'
        }

        if (
          firstByte === 0x75 &&
          this.matchesAscii(bytes, start + 1, 'ser-agent')
        ) {
          return 'user-agent'
        }

        return this.bytes.latin1Slice(bytes, start, end)
      case 12:
        return firstByte === 0x63 &&
          this.matchesAscii(bytes, start + 1, 'ontent-type')
          ? 'content-type'
          : this.bytes.latin1Slice(bytes, start, end)
      case 13:
        if (
          firstByte === 0x61 &&
          this.matchesAscii(bytes, start + 1, 'uthorization')
        ) {
          return 'authorization'
        }

        if (
          firstByte === 0x63 &&
          this.matchesAscii(bytes, start + 1, 'ache-control')
        ) {
          return 'cache-control'
        }

        return this.bytes.latin1Slice(bytes, start, end)
      case 14:
        return firstByte === 0x63 &&
          this.matchesAscii(bytes, start + 1, 'ontent-length')
          ? 'content-length'
          : this.bytes.latin1Slice(bytes, start, end)
      case 15:
        return firstByte === 0x61 &&
          this.matchesAscii(bytes, start + 1, 'ccept-encoding')
          ? 'accept-encoding'
          : this.bytes.latin1Slice(bytes, start, end)
      case 16:
        return firstByte === 0x63 &&
          this.matchesAscii(bytes, start + 1, 'ontent-encoding')
          ? 'content-encoding'
          : this.bytes.latin1Slice(bytes, start, end)
      case 17:
        return firstByte === 0x74 &&
          this.matchesAscii(bytes, start + 1, 'ransfer-encoding')
          ? 'transfer-encoding'
          : this.bytes.latin1Slice(bytes, start, end)
      default:
        return this.bytes.latin1Slice(bytes, start, end)
    }
  }
}
