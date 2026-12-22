import { RuntimeBytesHelper } from '../../../../runtime/bytes/index.ts'
import type { RuntimeBytes } from '../../../../runtime/types/index.ts'
import { HeaderSyntax } from '../../headers/syntax/index.ts'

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
   * Host header entry
   */
  private static readonly host: readonly [string, string, number] = [
    'Host',
    'host',
    0,
  ]

  /**
   * Date header entry
   */
  private static readonly date: readonly [string, string, number] = [
    'Date',
    'date',
    0,
  ]

  /**
   * Vary header entry
   */
  private static readonly vary: readonly [string, string, number] = [
    'Vary',
    'vary',
    HeaderSyntax.bitVary,
  ]

  /**
   * ETag header entry
   */
  private static readonly etag: readonly [string, string, number] = [
    'ETag',
    'etag',
    HeaderSyntax.bitEtag,
  ]

  /**
   * Accept header entry
   */
  private static readonly accept: readonly [string, string, number] = [
    'Accept',
    'accept',
    0,
  ]

  /**
   * Cookie header entry
   */
  private static readonly cookie: readonly [string, string, number] = [
    'Cookie',
    'cookie',
    0,
  ]

  /**
   * Origin header entry
   */
  private static readonly origin: readonly [string, string, number] = [
    'Origin',
    'origin',
    0,
  ]

  /**
   * Server header entry
   */
  private static readonly server: readonly [string, string, number] = [
    'Server',
    'server',
    0,
  ]

  /**
   * Connection header entry
   */
  private static readonly connection: readonly [string, string, number] = [
    'Connection',
    'connection',
    HeaderSyntax.bitConnection,
  ]

  /**
   * User-Agent header entry
   */
  private static readonly userAgent: readonly [string, string, number] = [
    'User-Agent',
    'user-agent',
    0,
  ]

  /**
   * Content-Type header entry
   */
  private static readonly contentType: readonly [string, string, number] = [
    'Content-Type',
    'content-type',
    HeaderSyntax.bitContentType,
  ]

  /**
   * Authorization header entry
   */
  private static readonly authorization: readonly [string, string, number] = [
    'Authorization',
    'authorization',
    0,
  ]

  /**
   * Cache-Control header entry
   */
  private static readonly cacheControl: readonly [string, string, number] = [
    'Cache-Control',
    'cache-control',
    HeaderSyntax.bitCacheControl,
  ]

  /**
   * Content-Length header entry
   */
  private static readonly contentLength: readonly [string, string, number] = [
    'Content-Length',
    'content-length',
    HeaderSyntax.bitContentLength,
  ]

  /**
   * Accept-Encoding header entry
   */
  private static readonly acceptEncoding: readonly [string, string, number] = [
    'Accept-Encoding',
    'accept-encoding',
    0,
  ]

  /**
   * Content-Encoding header entry
   */
  private static readonly contentEncoding: readonly [string, string, number] = [
    'Content-Encoding',
    'content-encoding',
    HeaderSyntax.bitContentEncoding,
  ]

  /**
   * Transfer-Encoding header entry
   */
  private static readonly transferEncoding: readonly [string, string, number] =
    ['Transfer-Encoding', 'transfer-encoding', HeaderSyntax.bitTransferEncoding]

  /**
   * Runtime byte helpers for zero-copy ASCII slicing
   */
  private readonly bytes: RuntimeBytes

  /**
   * Syntax bit produced by the most recent matchLower call, or -1
   */
  private matchedBit: number

  /**
   * Creates a header name matcher backed by the given byte helper
   * @param bytes byte slicing helper
   */
  public constructor(bytes: RuntimeBytes = RuntimeBytesHelper.shared) {
    this.bytes = bytes
    this.matchedBit = -1
  }

  /**
   * Syntax bit from the latest matchLower call, or -1 if unknown
   */
  public get lastBit(): number {
    return this.matchedBit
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
    const inlineEnd = Math.min(bound, start + 48)
    for (let index = start; index < inlineEnd; index++) {
      if (bytes[index] === 0x0a) return index
    }

    if (inlineEnd >= bound) return -1

    if (bytes.length - limit <= bound - inlineEnd) {
      const found = bytes.indexOf(0x0a, inlineEnd)
      return found !== -1 && found < bound ? found : -1
    }

    for (let index = inlineEnd; index < bound; index++) {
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
  ): readonly [string, string, number] | null {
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
          this.matchedBit = 0
          return 'host'
        }

        if (firstByte === 0x64 && this.matchesAscii(bytes, start + 1, 'ate')) {
          this.matchedBit = 0
          return 'date'
        }

        if (firstByte === 0x76 && this.matchesAscii(bytes, start + 1, 'ary')) {
          this.matchedBit = HeaderSyntax.bitVary
          return 'vary'
        }

        if (firstByte === 0x65 && this.matchesAscii(bytes, start + 1, 'tag')) {
          this.matchedBit = HeaderSyntax.bitEtag
          return 'etag'
        }

        this.matchedBit = -1
        return this.bytes.latin1Slice(bytes, start, end)
      case 6:
        if (
          firstByte === 0x61 &&
          this.matchesAscii(bytes, start + 1, 'ccept')
        ) {
          this.matchedBit = 0
          return 'accept'
        }

        if (
          firstByte === 0x63 &&
          this.matchesAscii(bytes, start + 1, 'ookie')
        ) {
          this.matchedBit = 0
          return 'cookie'
        }

        if (
          firstByte === 0x6f &&
          this.matchesAscii(bytes, start + 1, 'rigin')
        ) {
          this.matchedBit = 0
          return 'origin'
        }

        if (
          firstByte === 0x73 &&
          this.matchesAscii(bytes, start + 1, 'erver')
        ) {
          this.matchedBit = 0
          return 'server'
        }

        this.matchedBit = -1
        return this.bytes.latin1Slice(bytes, start, end)
      case 10:
        if (
          firstByte === 0x63 &&
          this.matchesAscii(bytes, start + 1, 'onnection')
        ) {
          this.matchedBit = HeaderSyntax.bitConnection
          return 'connection'
        }

        if (
          firstByte === 0x75 &&
          this.matchesAscii(bytes, start + 1, 'ser-agent')
        ) {
          this.matchedBit = 0
          return 'user-agent'
        }

        this.matchedBit = -1
        return this.bytes.latin1Slice(bytes, start, end)
      case 12:
        if (
          firstByte === 0x63 &&
          this.matchesAscii(bytes, start + 1, 'ontent-type')
        ) {
          this.matchedBit = HeaderSyntax.bitContentType
          return 'content-type'
        }

        this.matchedBit = -1
        return this.bytes.latin1Slice(bytes, start, end)
      case 13:
        if (
          firstByte === 0x61 &&
          this.matchesAscii(bytes, start + 1, 'uthorization')
        ) {
          this.matchedBit = 0
          return 'authorization'
        }

        if (
          firstByte === 0x63 &&
          this.matchesAscii(bytes, start + 1, 'ache-control')
        ) {
          this.matchedBit = HeaderSyntax.bitCacheControl
          return 'cache-control'
        }

        this.matchedBit = -1
        return this.bytes.latin1Slice(bytes, start, end)
      case 14:
        if (
          firstByte === 0x63 &&
          this.matchesAscii(bytes, start + 1, 'ontent-length')
        ) {
          this.matchedBit = HeaderSyntax.bitContentLength
          return 'content-length'
        }

        this.matchedBit = -1
        return this.bytes.latin1Slice(bytes, start, end)
      case 15:
        if (
          firstByte === 0x61 &&
          this.matchesAscii(bytes, start + 1, 'ccept-encoding')
        ) {
          this.matchedBit = 0
          return 'accept-encoding'
        }

        this.matchedBit = -1
        return this.bytes.latin1Slice(bytes, start, end)
      case 16:
        if (
          firstByte === 0x63 &&
          this.matchesAscii(bytes, start + 1, 'ontent-encoding')
        ) {
          this.matchedBit = HeaderSyntax.bitContentEncoding
          return 'content-encoding'
        }

        this.matchedBit = -1
        return this.bytes.latin1Slice(bytes, start, end)
      case 17:
        if (
          firstByte === 0x74 &&
          this.matchesAscii(bytes, start + 1, 'ransfer-encoding')
        ) {
          this.matchedBit = HeaderSyntax.bitTransferEncoding
          return 'transfer-encoding'
        }

        this.matchedBit = -1
        return this.bytes.latin1Slice(bytes, start, end)
      default:
        this.matchedBit = -1
        return this.bytes.latin1Slice(bytes, start, end)
    }
  }
}
