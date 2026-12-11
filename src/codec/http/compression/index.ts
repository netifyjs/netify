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
   * Most cached Accept-Encoding values kept per handler
   */
  private static readonly maxCachedValues: number = 64

  /**
   * Longest Accept-Encoding string eligible for caching
   */
  private static readonly maxCachedLength: number = 64

  /**
   * Shared negotiation caches keyed by algorithm preference order
   */
  private static readonly caches: Map<
    string,
    Map<string, CompressionAlgorithm | null>
  > = new Map<string, Map<string, CompressionAlgorithm | null>>()

  /**
   * Configured algorithms in server preference order
   */
  private readonly algorithms: readonly CompressionAlgorithm[]

  /**
   * Minimum body size in bytes to compress
   */
  private readonly minBytes: number

  /**
   * Pre-allocated zstd compression level options, or null
   */
  private readonly zstdLevelOption: {
    /**
     * Compression effort level
     */
    readonly level: number
  } | null

  /**
   * Pre-allocated gzip compression level options, or null
   */
  private readonly gzipLevelOption: {
    /**
     * Compression effort level
     */
    readonly level: -1 | 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9
  } | null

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
   * Cached negotiation outcomes for single Accept-Encoding header values
   */
  private readonly cache: Map<string, CompressionAlgorithm | null>

  /**
   * Scratch weight for zstd during negotiation
   */
  private zstdWeight: number

  /**
   * Scratch weight for gzip during negotiation
   */
  private gzipWeight: number

  /**
   * Scratch weight for wildcard during negotiation
   */
  private wildcardWeight: number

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
    const level = options.level ?? null
    this.zstdLevelOption =
      level === null
        ? null
        : {
            /**
             * Compression effort level
             */
            level,
          }
    this.gzipLevelOption =
      level === null
        ? null
        : {
            /**
             * Compression effort level
             */
            level: level as -1 | 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9,
          }
    this.filter = options.filter ?? null
    this.maxPending =
      options.maxPending ?? HttpCompressionHandler.defaultMaxPending
    this.pending = new RingQueue<CompressionAlgorithm | null>()
    this.pendingRequests =
      this.filter === null ? null : new RingQueue<HttpRequest>()
    this.cache = HttpCompressionHandler.cacheFor(unique)
    this.zstdWeight = -1
    this.gzipWeight = -1
    this.wildcardWeight = -1
  }

  /**
   * Shared negotiation cache for an algorithm preference order
   * @param algorithms deduplicated algorithm list
   */
  private static cacheFor(
    algorithms: readonly CompressionAlgorithm[],
  ): Map<string, CompressionAlgorithm | null> {
    const key = algorithms.join(',')
    let cache = HttpCompressionHandler.caches.get(key)
    if (cache === undefined) {
      cache = new Map<string, CompressionAlgorithm | null>()
      HttpCompressionHandler.caches.set(key, cache)
    }

    return cache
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
        const only = message.headers.getOnly('accept-encoding')
        if (only === null) {
          this.pending.push(null)
        } else if (only !== undefined) {
          this.pending.push(this.negotiateSingle(only))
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
    if (headers.size > 0) {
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
   * Picks the best encoding for a single Accept-Encoding header value using the bounded cache
   * @param value single Accept-Encoding header value
   */
  private negotiateSingle(value: string): CompressionAlgorithm | null {
    const cached = this.cache.get(value)
    if (cached !== undefined) return cached

    this.zstdWeight = -1
    this.gzipWeight = -1
    this.wildcardWeight = -1
    this.scanHeaderValue(value)
    const chosen = this.pickBest()

    if (
      value.length <= HttpCompressionHandler.maxCachedLength &&
      this.cache.size < HttpCompressionHandler.maxCachedValues
    ) {
      this.cache.set(value, chosen)
    }

    return chosen
  }

  /**
   * Picks the best mutually acceptable encoding from Accept-Encoding headers, or null
   * @param headers request headers containing Accept-Encoding
   */
  private negotiate(headers: HttpHeaders): CompressionAlgorithm | null {
    this.zstdWeight = -1
    this.gzipWeight = -1
    this.wildcardWeight = -1

    for (const headerValue of headers.getAll('accept-encoding')) {
      this.scanHeaderValue(headerValue)
    }

    return this.pickBest()
  }

  /**
   * Parses every comma-separated coding inside one Accept-Encoding header value
   * @param headerValue raw header value
   */
  private scanHeaderValue(headerValue: string): void {
    const total = headerValue.length
    let start = 0

    while (start <= total) {
      let end = headerValue.indexOf(',', start)
      if (end === -1) end = total

      let memberStart = start
      let memberEnd = end
      while (
        memberStart < memberEnd &&
        HttpCompressionHandler.isBlank(headerValue.charCodeAt(memberStart))
      ) {
        memberStart += 1
      }

      while (
        memberEnd > memberStart &&
        HttpCompressionHandler.isBlank(headerValue.charCodeAt(memberEnd - 1))
      ) {
        memberEnd -= 1
      }

      start = end + 1
      if (memberStart >= memberEnd) continue

      const semi = headerValue.indexOf(';', memberStart)
      const hasSemi = semi !== -1 && semi < memberEnd
      let codingEnd = hasSemi ? semi : memberEnd
      while (
        codingEnd > memberStart &&
        HttpCompressionHandler.isBlank(headerValue.charCodeAt(codingEnd - 1))
      ) {
        codingEnd -= 1
      }

      const coding = HttpCompressionHandler.matchCoding(
        headerValue,
        memberStart,
        codingEnd,
      )
      if (coding === 0) continue

      const weight = hasSemi
        ? HttpCompressionHandler.parseWeight(headerValue, semi + 1, memberEnd)
        : 1000
      if (weight < 0) continue

      if (coding === 1) {
        this.zstdWeight = HttpCompressionHandler.mergeWeight(
          this.zstdWeight,
          weight,
        )
      } else if (coding === 2) {
        this.gzipWeight = HttpCompressionHandler.mergeWeight(
          this.gzipWeight,
          weight,
        )
      } else {
        this.wildcardWeight = HttpCompressionHandler.mergeWeight(
          this.wildcardWeight,
          weight,
        )
      }
    }
  }

  /**
   * Selects the preferred algorithm from accumulated weights, or null
   */
  private pickBest(): CompressionAlgorithm | null {
    let best: CompressionAlgorithm | null = null
    let bestWeight = 0

    for (const algorithm of this.algorithms) {
      const explicit = algorithm === 'zstd' ? this.zstdWeight : this.gzipWeight
      const weight =
        explicit !== -1
          ? explicit
          : this.wildcardWeight !== -1
            ? this.wildcardWeight
            : 0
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
        if (this.zstdLevelOption === null) return Bun.zstdCompressSync(raw)
        return Bun.zstdCompressSync(raw, this.zstdLevelOption)
      }

      if (this.gzipLevelOption === null) return Bun.gzipSync(raw)
      return Bun.gzipSync(raw, this.gzipLevelOption)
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
   * Space or tab
   * @param code character code to test
   */
  private static isBlank(code: number): boolean {
    return code === 0x20 || code === 0x09
  }

  /**
   * Classifies a coding token range as 1 for zstd, 2 for gzip or x-gzip, 3 for wildcard, or 0
   * @param text raw header value
   * @param start token start offset
   * @param end token end offset
   */
  private static matchCoding(
    text: string,
    start: number,
    end: number,
  ): 0 | 1 | 2 | 3 {
    const length = end - start
    if (length === 1) return text.charCodeAt(start) === 0x2a ? 3 : 0

    if (length === 4) {
      const c0 = text.charCodeAt(start) | 0x20
      const c1 = text.charCodeAt(start + 1) | 0x20
      const c2 = text.charCodeAt(start + 2) | 0x20
      const c3 = text.charCodeAt(start + 3) | 0x20
      if (c0 === 0x7a && c1 === 0x73 && c2 === 0x74 && c3 === 0x64) return 1
      if (c0 === 0x67 && c1 === 0x7a && c2 === 0x69 && c3 === 0x70) return 2
      return 0
    }

    if (length === 6) {
      if (
        (text.charCodeAt(start) | 0x20) === 0x78 &&
        text.charCodeAt(start + 1) === 0x2d &&
        (text.charCodeAt(start + 2) | 0x20) === 0x67 &&
        (text.charCodeAt(start + 3) | 0x20) === 0x7a &&
        (text.charCodeAt(start + 4) | 0x20) === 0x69 &&
        (text.charCodeAt(start + 5) | 0x20) === 0x70
      ) {
        return 2
      }
    }

    return 0
  }

  /**
   * Parses semicolon parameters for a scaled quality weight in [0, 1000], or -1 if invalid
   * @param text raw header value
   * @param from offset past the first semicolon
   * @param limit end offset of the member
   */
  private static parseWeight(
    text: string,
    from: number,
    limit: number,
  ): number {
    let weight = 1000
    let seenWeight = false
    let start = from

    while (start <= limit) {
      let end = text.indexOf(';', start)
      if (end === -1 || end > limit) end = limit

      let paramStart = start
      let paramEnd = end
      while (
        paramStart < paramEnd &&
        HttpCompressionHandler.isBlank(text.charCodeAt(paramStart))
      ) {
        paramStart += 1
      }

      while (
        paramEnd > paramStart &&
        HttpCompressionHandler.isBlank(text.charCodeAt(paramEnd - 1))
      ) {
        paramEnd -= 1
      }

      start = end + 1
      if (paramStart >= paramEnd) continue

      const equals = text.indexOf('=', paramStart)
      if (equals === -1 || equals >= paramEnd) continue

      let keyEnd = equals
      while (
        keyEnd > paramStart &&
        HttpCompressionHandler.isBlank(text.charCodeAt(keyEnd - 1))
      ) {
        keyEnd -= 1
      }

      if (keyEnd - paramStart !== 1) continue
      const keyCode = text.charCodeAt(paramStart)
      if (keyCode !== 0x71 && keyCode !== 0x51) continue
      if (seenWeight) return -1

      let valueStart = equals + 1
      while (
        valueStart < paramEnd &&
        HttpCompressionHandler.isBlank(text.charCodeAt(valueStart))
      ) {
        valueStart += 1
      }

      const parsed = HttpCompressionHandler.parseQuality(
        text,
        valueStart,
        paramEnd,
      )
      if (parsed < 0) return -1

      weight = parsed
      seenWeight = true
    }

    return weight
  }

  /**
   * Parses an RFC 9110 qvalue into an integer weight in [0, 1000], or -1
   * @param text raw header value
   * @param start first character offset
   * @param end exclusive end offset
   */
  private static parseQuality(
    text: string,
    start: number,
    end: number,
  ): number {
    const length = end - start
    if (length === 0 || length > 5) return -1

    const first = text.charCodeAt(start)
    if (first === 0x30) {
      if (length === 1) return 0
      if (text.charCodeAt(start + 1) !== 0x2e) return -1

      let value = 0
      let scale = 100
      for (let index = start + 2; index < end; index++) {
        const digit = text.charCodeAt(index) - 0x30
        if (digit < 0 || digit > 9) return -1

        value += digit * scale
        scale = Math.trunc(scale / 10)
      }

      return value
    }

    if (first === 0x31) {
      if (length === 1) return 1000
      if (text.charCodeAt(start + 1) !== 0x2e) return -1

      for (let index = start + 2; index < end; index++) {
        if (text.charCodeAt(index) !== 0x30) return -1
      }

      return 1000
    }

    return -1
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
    else HttpCompressionHandler.appendVary(nextHeaders)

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

    HttpCompressionHandler.appendVary(headers)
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
      if (start === 0 && length === backing.length) {
        return backing as Uint8Array<ArrayBuffer>
      }

      return new Uint8Array(backing.buffer, backing.byteOffset + start, length)
    }

    const copy = new Uint8Array(length)
    copy.set(backing.subarray(start, start + length))
    return copy
  }
}
