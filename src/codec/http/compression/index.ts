import { ByteBuf } from '../../../buffer/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'
import { DuplexHandlerAdapter } from '../../../channel/handler/duplex/index.ts'
import { RingQueue } from '../../../queue/index.ts'
import type { CompressionAlgorithm } from '../../compression/index.ts'
import { DecoderError, EncoderError } from '../../error/index.ts'
import { HttpHeaders } from '../headers/index.ts'
import { FullHttpResponse } from '../message/full/response/index.ts'
import { HttpRequest } from '../message/request/index.ts'
import { HttpResponse } from '../message/response/index.ts'

/**
 * Settings for HttpCompressionHandler
 */
export type HttpCompressionOptions = {
  /**
   * Algorithms in server preference order, zstd then gzip by default
   */
  readonly algorithms?: readonly CompressionAlgorithm[]

  /**
   * Responses smaller than this many bytes stay raw, 512 by default
   */
  readonly minBytes?: number

  /**
   * Optional compression effort level
   */
  readonly level?: number

  /**
   * Decides whether a given request and response pair may be compressed
   */
  readonly filter?: (
    request: HttpRequest,
    response: FullHttpResponse,
  ) => boolean

  /**
   * Maximum pipelined requests tracked at once, 1024 by default
   */
  readonly maxPending?: number
}

/**
 * One parsed coding token and its quality weight
 */
type ParsedCoding = {
  /**
   * Lowercased content coding name or wildcard
   */
  readonly coding: string

  /**
   * Negotiated quality weight in [0, 1]
   */
  readonly weight: number
}

/**
 * Negotiates Accept-Encoding on inbound HTTP requests and compresses outbound full responses
 * @class
 */
export class HttpCompressionHandler extends DuplexHandlerAdapter {
  /**
   * Default algorithm preference order
   */
  public static readonly defaultAlgorithms: readonly CompressionAlgorithm[] = [
    'zstd',
    'gzip',
  ]

  /**
   * Default body size threshold in bytes
   */
  public static readonly defaultMinBytes: number = 512

  /**
   * Default cap on queued pipelined requests
   */
  public static readonly defaultMaxPending: number = 1024

  /**
   * Configured algorithms in server preference order
   */
  private readonly algorithms: readonly CompressionAlgorithm[]

  /**
   * Minimum body size in bytes to compress
   */
  private readonly minBytes: number

  /**
   * Optional compression effort level, or null
   */
  private readonly level: number | null

  /**
   * Optional predicate controlling compression per exchange, or null
   */
  private readonly filter:
    ((request: HttpRequest, response: FullHttpResponse) => boolean) | null

  /**
   * Maximum pipelined requests held in pending
   */
  private readonly maxPending: number

  /**
   * Negotiated encoding per in-flight request in pipeline order
   */
  private readonly pending: RingQueue<CompressionAlgorithm | null>

  /**
   * Requests paired with pending encodings for filter evaluation, or null
   */
  private readonly pendingRequests: RingQueue<HttpRequest> | null

  /**
   * Validates compression settings and sets up the request queue
   * @param options algorithms, minimum size and effort level
   */
  public constructor(options: HttpCompressionOptions = {}) {
    super()

    const reason = HttpCompressionHandler.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    const requested =
      options.algorithms ?? HttpCompressionHandler.defaultAlgorithms
    const unique: CompressionAlgorithm[] = []
    for (const algorithm of requested) {
      if (!unique.includes(algorithm)) unique.push(algorithm)
    }

    this.algorithms = unique
    this.minBytes = options.minBytes ?? HttpCompressionHandler.defaultMinBytes
    this.level = options.level ?? null
    this.filter = options.filter ?? null
    this.maxPending =
      options.maxPending ?? HttpCompressionHandler.defaultMaxPending
    this.pending = new RingQueue<CompressionAlgorithm | null>()
    this.pendingRequests =
      this.filter === null ? null : new RingQueue<HttpRequest>()
  }

  /**
   * Records the preferred response encoding for each inbound HTTP request
   * @param context pipeline slot
   * @param message inbound HTTP object
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    if (message instanceof HttpRequest) {
      if (this.pending.length >= this.maxPending) {
        context.fireExceptionCaught(
          new DecoderError('Too many pending requests'),
        )
        void context.close()
        return
      }

      if (message.method.name === 'HEAD') {
        this.pending.push(null)
      } else {
        const first = message.headers.get('accept-encoding')
        if (first === null) {
          this.pending.push(null)
        } else {
          this.pending.push(this.negotiate(message.headers))
        }
      }

      this.pendingRequests?.push(message)
    }

    context.fireChannelRead(message)
  }

  /**
   * Drops queued request encodings after the connection closes
   * @param context pipeline slot
   */
  public override channelInactive(context: HandlerContext): void {
    this.pending.clear()
    this.pendingRequests?.clear()
    context.fireChannelInactive()
  }

  /**
   * Compresses eligible outbound full responses and forwards everything else
   * @param context pipeline slot
   * @param message outbound HTTP object
   */
  public override write(context: HandlerContext, message: unknown): void {
    if (!(message instanceof HttpResponse)) {
      context.write(message)
      return
    }

    if (message.status.isInformational) {
      context.write(message)
      return
    }

    const algorithm = this.pending.shift() ?? null
    const request = this.pendingRequests?.shift() ?? null
    if (!(message instanceof FullHttpResponse)) {
      context.write(message)
      return
    }

    const code = message.status.code
    if (code === 204 || code === 206 || code === 304) {
      context.write(message)
      return
    }

    const bodySize = message.content.readableBytes
    if (bodySize === 0 || bodySize < this.minBytes) {
      context.write(message)
      return
    }

    const headers = message.headers
    if (
      headers.has('content-encoding') ||
      headers.has('content-range') ||
      headers.hasToken('cache-control', 'no-transform')
    ) {
      context.write(message)
      return
    }

    const contentType = headers.get('content-type')
    if (
      contentType !== null &&
      HttpCompressionHandler.isIncompressibleType(contentType)
    ) {
      context.write(message)
      return
    }

    if (
      this.filter !== null &&
      request !== null &&
      !this.filter(request, message)
    ) {
      context.write(message)
      return
    }

    if (algorithm === null) {
      context.write(HttpCompressionHandler.withVary(message))
      return
    }

    const raw = HttpCompressionHandler.sliceBytes(
      message.content,
      message.content.readerIndex,
      bodySize,
    )
    const compressed = this.compress(raw, algorithm)
    if (compressed.length >= bodySize) {
      context.write(HttpCompressionHandler.withVary(message))
      return
    }

    const nextHeaders = headers.copy()
    HttpCompressionHandler.addVary(nextHeaders)
    HttpCompressionHandler.weakenEtag(nextHeaders)
    nextHeaders.set('Content-Encoding', algorithm)
    if (!nextHeaders.hasTransferEncoding) {
      nextHeaders.set('Content-Length', compressed.length)
    }

    const out = new FullHttpResponse(
      message.status,
      ByteBuf.wrap(compressed),
      message.version,
      nextHeaders,
      message.rawTrailers ?? undefined,
    )
    context.write(out)
  }

  /**
   * Picks the best mutually acceptable encoding from Accept-Encoding headers, or null
   * @param headers request headers containing Accept-Encoding
   */
  private negotiate(headers: HttpHeaders): CompressionAlgorithm | null {
    let zstdWeight = -1
    let gzipWeight = -1
    let wildcardWeight = -1

    for (const headerValue of headers.getAll('accept-encoding')) {
      let start = 0
      while (start <= headerValue.length) {
        let end = headerValue.indexOf(',', start)
        if (end === -1) end = headerValue.length

        const part = HttpHeaders.trim(headerValue.slice(start, end))
        start = end + 1
        if (part === '') continue

        const parsed = HttpCompressionHandler.parseCoding(part)
        if (parsed === null) continue

        if (parsed.coding === 'zstd') {
          zstdWeight = HttpCompressionHandler.mergeWeight(
            zstdWeight,
            parsed.weight,
          )
        } else if (parsed.coding === 'gzip' || parsed.coding === 'x-gzip') {
          gzipWeight = HttpCompressionHandler.mergeWeight(
            gzipWeight,
            parsed.weight,
          )
        } else if (parsed.coding === '*') {
          wildcardWeight = HttpCompressionHandler.mergeWeight(
            wildcardWeight,
            parsed.weight,
          )
        }
      }
    }

    let best: CompressionAlgorithm | null = null
    let bestWeight = 0

    for (const algorithm of this.algorithms) {
      const explicit = algorithm === 'zstd' ? zstdWeight : gzipWeight
      const weight =
        explicit !== -1 ? explicit : wildcardWeight !== -1 ? wildcardWeight : 0
      if (weight > bestWeight) {
        best = algorithm
        bestWeight = weight
      }
    }

    return best
  }

  /**
   * Compresses response bytes using the chosen algorithm
   * @param raw uncompressed response bytes
   * @param algorithm chosen content encoding
   */
  private compress(
    raw: Uint8Array<ArrayBuffer>,
    algorithm: CompressionAlgorithm,
  ): Uint8Array {
    try {
      if (algorithm === 'zstd') {
        if (this.level === null) return Bun.zstdCompressSync(raw)
        return Bun.zstdCompressSync(raw, {
          /**
           * Compression effort level
           */
          level: this.level,
        })
      }

      if (this.level === null) return Bun.gzipSync(raw)
      return Bun.gzipSync(raw, {
        /**
         * Compression effort level
         */
        level: this.level as -1 | 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9,
      })
    } catch (cause) {
      throw new EncoderError('Compression failed', { cause })
    }
  }

  /**
   * Why the options are unusable, or null
   * @param options caller settings
   */
  private static refusal(options: HttpCompressionOptions): string | null {
    const algorithms =
      options.algorithms ?? HttpCompressionHandler.defaultAlgorithms
    if (algorithms.length === 0) {
      return 'Compression algorithms are invalid'
    }

    let hasZstd = false
    let hasGzip = false
    for (const algorithm of algorithms) {
      const value: string = algorithm
      if (value === 'zstd') {
        hasZstd = true
      } else if (value === 'gzip') {
        hasGzip = true
      } else {
        return 'Compression algorithm is invalid'
      }
    }

    const minBytes = options.minBytes ?? HttpCompressionHandler.defaultMinBytes
    if (!Number.isInteger(minBytes) || minBytes < 0) {
      return 'Minimum bytes is invalid'
    }

    const maxPending =
      options.maxPending ?? HttpCompressionHandler.defaultMaxPending
    if (!Number.isInteger(maxPending) || maxPending <= 0) {
      return 'Pending limit is invalid'
    }

    const level = options.level
    if (level !== undefined) {
      if (!Number.isInteger(level)) return 'Compression level is invalid'
      if (hasZstd && (level < 1 || level > 22)) {
        return 'Compression level is invalid'
      }

      if (hasGzip && (level < -1 || level > 9)) {
        return 'Compression level is invalid'
      }
    }

    return null
  }

  /**
   * Parses one Accept-Encoding member and its optional q weight, or null
   * @param entry trimmed comma-separated member
   */
  private static parseCoding(entry: string): ParsedCoding | null {
    const semi = entry.indexOf(';')
    if (semi === -1) {
      return {
        coding: entry.toLowerCase(),
        weight: 1,
      }
    }

    const coding = HttpHeaders.trim(entry.slice(0, semi)).toLowerCase()
    if (coding === '') return null

    let weight = 1
    let seenWeight = false
    let start = semi + 1
    while (start <= entry.length) {
      let end = entry.indexOf(';', start)
      if (end === -1) end = entry.length

      const param = HttpHeaders.trim(entry.slice(start, end))
      start = end + 1
      if (param === '') continue

      const equals = param.indexOf('=')
      if (equals === -1) continue

      const key = HttpHeaders.trim(param.slice(0, equals)).toLowerCase()
      if (key !== 'q') continue
      if (seenWeight) return null

      const parsed = HttpCompressionHandler.parseQuality(
        HttpHeaders.trim(param.slice(equals + 1)),
      )
      if (parsed === null) return null

      weight = parsed
      seenWeight = true
    }

    return { coding, weight }
  }

  /**
   * Parses an RFC 9110 qvalue in [0, 1] with up to three decimal places, or null
   * @param text raw quality value
   */
  private static parseQuality(text: string): number | null {
    const length = text.length
    if (length === 0 || length > 5) return null

    const first = text.charCodeAt(0)
    if (first === 0x30) {
      if (length === 1) return 0
      if (text.charCodeAt(1) !== 0x2e) return null

      for (let index = 2; index < length; index++) {
        const code = text.charCodeAt(index)
        if (code < 0x30 || code > 0x39) return null
      }

      return Number(text)
    }

    if (first === 0x31) {
      if (length === 1) return 1
      if (text.charCodeAt(1) !== 0x2e) return null

      for (let index = 2; index < length; index++) {
        if (text.charCodeAt(index) !== 0x30) return null
      }

      return 1
    }

    return null
  }

  /**
   * Combines repeated weights for the same coding, keeping zero exclusions
   * @param current previous weight, or -1
   * @param incoming newly parsed weight
   */
  private static mergeWeight(current: number, incoming: number): number {
    if (current === -1) return incoming
    if (current === 0 || incoming === 0) return 0

    return incoming > current ? incoming : current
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
   * Returns a response with Vary: Accept-Encoding added if not already present
   * @param response eligible uncompressed response
   */
  private static withVary(response: FullHttpResponse): FullHttpResponse {
    const headers = response.headers
    if (
      headers.hasToken('vary', 'accept-encoding') ||
      headers.hasToken('vary', '*')
    ) {
      return response
    }

    const nextHeaders = headers.copy()
    HttpCompressionHandler.addVary(nextHeaders)
    return new FullHttpResponse(
      response.status,
      response.content,
      response.version,
      nextHeaders,
      response.rawTrailers ?? undefined,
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
    if (
      headers.hasToken('vary', 'accept-encoding') ||
      headers.hasToken('vary', '*')
    ) {
      return
    }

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

  /**
   * Returns an ArrayBuffer-backed view for a ByteBuf slice
   * @param buffer source buffer
   * @param offset reader-relative start offset
   * @param length byte count
   */
  private static sliceBytes(
    buffer: ByteBuf,
    offset: number,
    length: number,
  ): Uint8Array<ArrayBuffer> {
    const backing = buffer.array
    const start = buffer.arrayOffset + offset
    if (backing.buffer instanceof ArrayBuffer) {
      return new Uint8Array(backing.buffer, backing.byteOffset + start, length)
    }

    const copy = new Uint8Array(length)
    copy.set(backing.subarray(start, start + length))
    return copy
  }
}
