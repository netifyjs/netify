import type { ByteBuf } from '../../../../buffer/index.ts'
import type { CompressionAlgorithm } from '../../../compression/index.ts'
import { HttpHeaders } from '../../headers/index.ts'
import { FullHttpResponse } from '../../message/full/response/index.ts'

/**
 * Checks response eligibility and rewrites headers for HTTP compression
 * @class
 */
export class CompressionPolicy {
  /**
   * Minimum body size in bytes to compress
   */
  private readonly minBytes: number

  /**
   * Sets up compression rules with the minimum payload size
   * @param minBytes minimum body size threshold in bytes
   */
  public constructor(minBytes: number) {
    this.minBytes = minBytes
  }

  /**
   * Whether a full response qualifies for compression based on status, size and headers
   * @param response candidate full HTTP response
   */
  public isEligible(response: FullHttpResponse): boolean {
    const code = response.status.code
    if (code === 204 || code === 206 || code === 304) return false

    const bodySize = response.content.readableBytes
    if (bodySize === 0 || bodySize < this.minBytes) return false

    const headers = response.headers
    if (headers.size === 0) return true
    if (
      headers.has('content-encoding') ||
      headers.has('content-range') ||
      headers.hasToken('cache-control', 'no-transform')
    ) {
      return false
    }

    const contentType = headers.get('content-type')
    if (
      contentType !== null &&
      CompressionPolicy.isIncompressibleType(contentType)
    ) {
      return false
    }

    return true
  }

  /**
   * Copies headers and applies Vary, weak ETag, Content-Encoding and Content-Length
   * @param headers original response headers
   * @param algorithm chosen compression algorithm
   * @param compressedLength byte length of the compressed payload
   */
  public compressedHeaders(
    headers: HttpHeaders,
    algorithm: CompressionAlgorithm,
    compressedLength: number,
  ): HttpHeaders {
    const nextHeaders = headers.copy()
    CompressionPolicy.addVary(nextHeaders)
    CompressionPolicy.weakenEtag(nextHeaders)
    nextHeaders.set('Content-Encoding', algorithm)
    if (!nextHeaders.hasTransferEncoding) {
      nextHeaders.set('Content-Length', compressedLength)
    }

    return nextHeaders
  }

  /**
   * Returns a response with Vary: Accept-Encoding added if absent
   * @param response eligible uncompressed response
   */
  public withVary(response: FullHttpResponse): FullHttpResponse {
    const headers = response.headers
    const vary = headers.get('vary')
    if (
      vary !== null &&
      (headers.hasToken('vary', 'accept-encoding') ||
        headers.hasToken('vary', '*'))
    ) {
      return response
    }

    const nextHeaders = headers.copy()
    if (vary === null) nextHeaders.set('Vary', 'Accept-Encoding')
    else CompressionPolicy.appendVary(nextHeaders)

    return new FullHttpResponse(
      response.status,
      response.content,
      response.version,
      nextHeaders,
      response.rawTrailers ?? undefined,
    )
  }

  /**
   * Returns an ArrayBuffer-backed view for a ByteBuf slice
   * @param buffer source buffer
   * @param offset reader-relative start offset
   * @param length byte count
   */
  public sliceBytes(
    buffer: ByteBuf,
    offset: number,
    length: number,
  ): Uint8Array<ArrayBuffer> {
    const backing = buffer.array
    const start = buffer.arrayOffset + offset
    if (backing.buffer instanceof ArrayBuffer) {
      if (start === 0 && length === backing.length) {
        return backing as Uint8Array<ArrayBuffer>
      }

      return new Uint8Array(backing.buffer, backing.byteOffset + start, length)
    }

    const copy = new Uint8Array(length)
    copy.set(backing.subarray(start, start + length))
    return copy
  }

  /**
   * True for media types that are already compressed or opaque binary
   * @param contentType raw Content-Type header value
   */
  private static isIncompressibleType(contentType: string): boolean {
    const semi = contentType.indexOf(';')
    const raw = semi === -1 ? contentType : contentType.slice(0, semi)
    const mime = HttpHeaders.trim(raw).toLowerCase()
    if (mime === 'image/svg+xml') return false
    if (
      mime.startsWith('image/') ||
      mime.startsWith('video/') ||
      mime.startsWith('audio/') ||
      mime.startsWith('font/woff')
    ) {
      return true
    }

    return (
      mime === 'application/zip' ||
      mime === 'application/gzip' ||
      mime === 'application/zstd' ||
      mime === 'application/br' ||
      mime === 'application/octet-stream'
    )
  }

  /**
   * Converts a strong ETag into a weak ETag on a compressed representation
   * @param headers mutable response headers
   */
  private static weakenEtag(headers: HttpHeaders): void {
    const etag = headers.get('etag')
    if (etag === null) return

    const trimmed = HttpHeaders.trim(etag)
    if (trimmed.startsWith('"')) {
      headers.set('ETag', `W/${trimmed}`)
    }
  }

  /**
   * Ensures Vary includes Accept-Encoding without duplicating existing entries
   * @param headers mutable response headers
   */
  private static addVary(headers: HttpHeaders): void {
    if (headers.get('vary') === null) {
      headers.set('Vary', 'Accept-Encoding')
      return
    }

    if (
      headers.hasToken('vary', 'accept-encoding') ||
      headers.hasToken('vary', '*')
    ) {
      return
    }

    CompressionPolicy.appendVary(headers)
  }

  /**
   * Appends Accept-Encoding to existing Vary header values
   * @param headers mutable response headers that already contain Vary
   */
  private static appendVary(headers: HttpHeaders): void {
    const existing = headers
      .getAll('vary')
      .map((value: string): string => HttpHeaders.trim(value))
      .filter((value: string): boolean => value !== '')
    if (existing.length === 0) {
      headers.set('Vary', 'Accept-Encoding')
      return
    }

    headers.set('Vary', `${existing.join(', ')}, Accept-Encoding`)
  }
}
