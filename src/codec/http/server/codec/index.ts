import type { HandlerContext } from '../../../../channel/context/index.ts'
import { DuplexHandlerAdapter } from '../../../../channel/handler/duplex/index.ts'
import type { RuntimeTimeout } from '../../../../runtime/types/index.ts'
import { HeadDeadline } from '../../decoder/deadline/index.ts'
import type { HttpDecoderOptions } from '../../decoder/options/index.ts'
import type { HttpRequestDecoder } from '../../decoder/request/index.ts'
import { HttpResponseEncoder } from '../../encoder/response/index.ts'
import { FullHttpResponse } from '../../message/full/response/index.ts'
import { LastHttpContent } from '../../message/last/index.ts'
import { HttpResponse } from '../../message/response/index.ts'
import { ServerRequestDecoder } from '../decoder/index.ts'

/**
 * Server codec settings
 */
export type HttpServerCodecOptions = HttpDecoderOptions & {
  /**
   * Answer bad requests before closing, on by default
   */
  readonly answerBadRequests?: boolean

  /**
   * Milliseconds an idle keep-alive connection stays open between requests, 0 for off
   */
  readonly keepAliveTimeout?: number

  /**
   * Responses served on one connection before closing, 0 for unlimited
   */
  readonly maxRequestsPerConnection?: number
}

/**
 * Server side HTTP in one handler, requests in and responses out
 * @class
 */
export class HttpServerCodec extends DuplexHandlerAdapter {
  /**
   * 10 s for a request head
   */
  public static readonly defaultHeaderTimeout: number = 10_000

  /**
   * Minimum keep-alive timeout eligible for the shared coarse clock
   */
  private static readonly coarseThreshold: number = 200

  /**
   * Tick cadence for the shared coarse keep-alive clock in milliseconds
   */
  private static readonly coarseIntervalMs: number = 50

  /**
   * Active codecs currently using the shared coarse clock
   */
  private static coarseActive = 0

  /**
   * Cached monotonic timestamp updated by the shared coarse clock
   */
  private static coarseNow = 0

  /**
   * Shared unref'd interval handle updating coarseNow, or null
   */
  private static coarseTimer: RuntimeTimeout | null = null

  /**
   * Handles everything inbound
   */
  private readonly decoder: HttpRequestDecoder

  /**
   * Handles everything outbound
   */
  private readonly encoder: HttpResponseEncoder

  /**
   * Idle timeout between responses in milliseconds, 0 for off
   */
  private readonly keepAliveTimeout: number

  /**
   * Whether this codec reads idle timestamps from the shared coarse clock
   */
  private readonly useCoarseClock: boolean

  /**
   * Whether this codec currently holds a reference to the shared coarse clock
   */
  private clockAcquired: boolean

  /**
   * Completed responses allowed before closing, 0 for unlimited
   */
  private readonly maxRequestsPerConnection: number

  /**
   * Responses completed so far on this connection
   */
  private completedResponses: number

  /**
   * Decoded requests still waiting for a final response
   */
  private inFlight: number

  /**
   * Whether the current response head is informational 1xx
   */
  private informational: boolean

  /**
   * Whether the channel should close right after flushing
   */
  private closeAfterFlush: boolean

  /**
   * Active keep-alive idle timer, or null
   */
  private idleTimer: RuntimeTimeout | null

  /**
   * Timestamp from performance.now at which the connection became idle, or -1
   */
  private idleSince: number

  /**
   * Channel context saved for closing after keep-alive expiry, or null
   */
  private idleContext: HandlerContext | null

  /**
   * Sets up both halves
   * @param options limits for incoming requests
   */
  public constructor(options: HttpServerCodecOptions = {}) {
    super()

    const reason = HttpServerCodec.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    const limits: HttpDecoderOptions = {
      ...options,
      /**
       * Slow heads get cut off
       */
      headerTimeout:
        options.headerTimeout ?? HttpServerCodec.defaultHeaderTimeout,
    }
    const keepAliveTimeout = options.keepAliveTimeout ?? 0

    this.encoder = new HttpResponseEncoder()
    this.decoder = new ServerRequestDecoder(
      limits,
      this.encoder,
      options.answerBadRequests !== false,
      keepAliveTimeout > 0
        ? (): void => {
            this.inFlight += 1
          }
        : null,
    )
    this.keepAliveTimeout = keepAliveTimeout
    this.useCoarseClock = keepAliveTimeout >= HttpServerCodec.coarseThreshold
    this.clockAcquired = false
    this.maxRequestsPerConnection = options.maxRequestsPerConnection ?? 0
    this.completedResponses = 0
    this.inFlight = 0
    this.informational = false
    this.closeAfterFlush = false
    this.idleTimer = null
    this.idleSince = -1
    this.idleContext = null
  }

  /**
   * Checks server codec limits before setup
   * @param options caller settings
   */
  private static refusal(options: HttpServerCodecOptions): string | null {
    const idle = options.keepAliveTimeout ?? 0
    if (!Number.isFinite(idle) || idle < 0 || idle > HeadDeadline.longest) {
      return 'Timeout is invalid'
    }

    const maxRequests = options.maxRequestsPerConnection ?? 0
    if (!Number.isInteger(maxRequests) || maxRequests < 0) {
      return 'Limit is invalid'
    }

    return null
  }

  /**
   * Starts the request deadline on activation and passes activation on
   * @param context the handler's context
   */
  public override channelActive(context: HandlerContext): void {
    this.decoder.channelActive(context)
  }

  /**
   * Hands inbound bytes to the request decoder
   * @param context where requests go
   * @param message raw bytes, usually
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    this.idleSince = -1

    this.decoder.channelRead(context, message)
  }

  /**
   * Lets the decoder finish up after the connection drops
   * @param context the handler's context
   */
  public override channelInactive(context: HandlerContext): void {
    this.disarmIdle()
    this.decoder.channelInactive(context)
  }

  /**
   * Forwards leftover bytes after an upgrade
   * @param context where the leftovers go
   */
  public handlerRemoved(context: HandlerContext): void {
    this.disarmIdle()
    this.decoder.handlerRemoved(context)
  }

  /**
   * Hands outbound responses to the encoder
   * @param context where the bytes go
   * @param message a response head, body chunk or full response
   */
  public override write(context: HandlerContext, message: unknown): void {
    if (this.maxRequestsPerConnection === 0 && this.keepAliveTimeout === 0) {
      this.encoder.write(context, message)
      return
    }

    let outgoing = message
    if (message instanceof HttpResponse) {
      this.informational = message.status.code < 200
      if (
        !this.informational &&
        this.maxRequestsPerConnection > 0 &&
        this.completedResponses + 1 >= this.maxRequestsPerConnection
      ) {
        const headers = message.headers.copy()
        headers.set('Connection', 'close')
        outgoing =
          message instanceof FullHttpResponse
            ? new FullHttpResponse(
                message.status,
                message.content,
                message.version,
                headers,
                message.rawTrailers ?? undefined,
              )
            : new HttpResponse(message.status, message.version, headers)
      }
    }

    this.encoder.write(context, outgoing)

    const finished =
      (message instanceof FullHttpResponse ||
        message instanceof LastHttpContent) &&
      this.encoder.idle
    if (!finished) return

    if (this.informational) {
      this.informational = false
      return
    }

    if (this.inFlight > 0) this.inFlight -= 1

    if (this.maxRequestsPerConnection > 0) {
      this.completedResponses += 1
      if (this.completedResponses >= this.maxRequestsPerConnection) {
        this.closeAfterFlush = true
      }
    }

    if (
      this.keepAliveTimeout > 0 &&
      !this.closeAfterFlush &&
      this.inFlight === 0
    ) {
      this.armIdle(context)
    }
  }

  /**
   * Flushes outbound bytes and closes after the final allowed response
   * @param context where the flush goes
   */
  public override flush(context: HandlerContext): void {
    context.flush()
    if (!this.closeAfterFlush) return

    this.closeAfterFlush = false
    this.disarmIdle()
    void context.close()
  }

  /**
   * Cancels any keep-alive timer before closing
   * @param context where the close goes
   */
  public override close(context: HandlerContext): void {
    this.disarmIdle()
    void context.close()
  }

  /**
   * Marks the connection idle and arms the idle timer if needed
   * @param context channel slot to close on expiry
   */
  private armIdle(context: HandlerContext): void {
    if (this.useCoarseClock) {
      if (!this.clockAcquired) this.acquireClock()
      this.idleSince = HttpServerCodec.coarseNow
    } else {
      this.idleSince = performance.now()
    }

    this.idleContext = context
    if (this.idleTimer !== null) return

    this.scheduleIdle(this.keepAliveTimeout)
  }

  /**
   * Schedules the idle check and re-arms if activity moved the deadline forward
   * @param delay milliseconds to wait before checking idle duration
   */
  private scheduleIdle(delay: number): void {
    const timer = setTimeout((): void => {
      this.idleTimer = null
      const since = this.idleSince
      const context = this.idleContext
      if (since < 0 || context?.channel.isActive !== true) return

      const current = this.useCoarseClock
        ? HttpServerCodec.coarseNow
        : performance.now()
      const remaining = this.keepAliveTimeout - (current - since)
      if (remaining > 1) {
        const nextDelay = this.useCoarseClock
          ? Math.max(Math.ceil(remaining), HttpServerCodec.coarseIntervalMs)
          : Math.ceil(remaining)
        this.scheduleIdle(nextDelay)
        return
      }

      this.idleSince = -1
      this.idleContext = null
      this.releaseClock()
      void context.close()
    }, delay)
    timer.unref()
    this.idleTimer = timer
  }

  /**
   * Clears any pending keep-alive idle timer
   */
  private disarmIdle(): void {
    this.idleSince = -1
    this.idleContext = null
    this.releaseClock()
    if (this.idleTimer === null) return

    clearTimeout(this.idleTimer)
    this.idleTimer = null
  }

  /**
   * Registers this codec with the shared coarse keep-alive clock
   */
  private acquireClock(): void {
    this.clockAcquired = true
    HttpServerCodec.coarseActive += 1
    if (HttpServerCodec.coarseActive > 1) return

    HttpServerCodec.coarseNow = performance.now()
    const timer = setInterval((): void => {
      HttpServerCodec.coarseNow = performance.now()
    }, HttpServerCodec.coarseIntervalMs)
    timer.unref()
    HttpServerCodec.coarseTimer = timer
  }

  /**
   * Releases this codec from the shared coarse keep-alive clock
   */
  private releaseClock(): void {
    if (!this.clockAcquired) return

    this.clockAcquired = false
    HttpServerCodec.coarseActive -= 1
    if (
      HttpServerCodec.coarseActive === 0 &&
      HttpServerCodec.coarseTimer !== null
    ) {
      clearInterval(HttpServerCodec.coarseTimer)
      HttpServerCodec.coarseTimer = null
    }
  }
}
