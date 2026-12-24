import { ByteBuf } from '../../../../buffer/index.ts'
import type { HandlerContext } from '../../../../channel/context/index.ts'
import { DuplexHandlerAdapter } from '../../../../channel/handler/duplex/index.ts'
import { RingQueue } from '../../../../buffer/queue/index.ts'
import { Runtime } from '../../../../runtime/index.ts'
import type { CompressionAlgorithm } from '../../../compression/index.ts'
import { DecoderError, EncoderError } from '../../../../error/index.ts'
import { FullHttpResponse } from '../../message/full/response/index.ts'
import { HttpRequest } from '../../message/request/index.ts'
import { HttpResponse } from '../../message/response/index.ts'
import { EncodingNegotiator } from '../negotiate/index.ts'
import { CompressionPolicy } from '../policy/index.ts'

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
   * Response eligibility and header rewrite policy
   */
  private readonly policy: CompressionPolicy

  /**
   * Optional compression effort level
   */
  private readonly level: number | undefined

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
   * Accept-Encoding negotiator for this handler
   */
  private readonly negotiator: EncodingNegotiator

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

    this.policy = new CompressionPolicy(
      options.minBytes ?? HttpCompressionHandler.defaultMinBytes,
    )
    this.level = options.level
    this.filter = options.filter ?? null
    this.maxPending =
      options.maxPending ?? HttpCompressionHandler.defaultMaxPending
    this.negotiator = new EncodingNegotiator(unique)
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
        const only = message.headers.getOnly('accept-encoding')
        if (only === null) {
          this.pending.push(null)
        } else if (only !== undefined) {
          this.pending.push(this.negotiator.negotiateSingle(only))
        } else {
          this.pending.push(this.negotiator.negotiate(message.headers))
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

    if (!this.policy.isEligible(message)) {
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
      context.write(this.policy.withVary(message))
      return
    }

    const bodySize = message.content.readableBytes
    const raw = this.policy.sliceBytes(
      message.content,
      message.content.readerIndex,
      bodySize,
    )
    const compressed = this.compress(raw, algorithm)
    if (compressed.length >= bodySize) {
      context.write(this.policy.withVary(message))
      return
    }

    const nextHeaders = this.policy.compressedHeaders(
      message.headers,
      algorithm,
      compressed.length,
    )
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
        return Runtime.current.zstdCompressSync(raw, this.level)
      }

      return Runtime.current.gzipCompressSync(raw, this.level)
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
}
