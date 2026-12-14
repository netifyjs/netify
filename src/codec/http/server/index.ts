import { DuplexHandlerAdapter } from '../../../channel/handler/duplex/index.ts'
import { HeadDeadline } from '../decoder/deadline/index.ts'
import { HttpDecoderError } from '../decoder/error/index.ts'
import type { HttpDecoderOptions } from '../decoder/object/index.ts'
import { HttpRequestDecoder } from '../decoder/request/index.ts'
import { HttpResponseEncoder } from '../encoder/response/index.ts'
import { FullHttpResponse } from '../message/full/response/index.ts'
import type { HttpObject } from '../message/index.ts'
import { LastHttpContent } from '../message/last/index.ts'
import { HttpRequest } from '../message/request/index.ts'
import { HttpResponse } from '../message/response/index.ts'
import { HttpResponseStatus } from '../status/index.ts'
import type { ByteBuf } from '../../../buffer/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'
import type { RuntimeTimeout } from '../../../runtime/types/index.ts'

/**
 * Server codec settings, with headerTimeout at 10 s unless set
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
 * Request decoder that counts decoded requests and optionally answers bad ones
 * @class
 */
class ServerRequestDecoder extends HttpRequestDecoder {
  /**
   * Encoder the error replies go through
   */
  private readonly encoder: HttpResponseEncoder

  /**
   * Whether bad requests receive an error response before closing
   */
  private readonly answerBadRequests: boolean

  /**
   * Called once for each decoded request head, or null
   */
  private readonly onRequest: (() => void) | null

  /**
   * Shares the codec's encoder and request counter
   * @param options size limits for incoming requests
   * @param encoder the codec's outbound half
   * @param answerBadRequests whether bad requests get a reply
   * @param onRequest called for each decoded request, or null
   */
  public constructor(
    options: HttpDecoderOptions,
    encoder: HttpResponseEncoder,
    answerBadRequests: boolean,
    onRequest: (() => void) | null,
  ) {
    super(options)

    this.encoder = encoder
    this.answerBadRequests = answerBadRequests
    this.onRequest = onRequest
  }

  /**
   * Answers 408 before hanging up on a slow head
   * @param context where the answer and the close go
   * @param error carries a 408
   */
  protected override timedOut(
    context: HandlerContext,
    error: HttpDecoderError,
  ): void {
    if (!this.answerBadRequests) {
      super.timedOut(context, error)
      return
    }

    this.refuse(context, error)
    context.fireExceptionCaught(error)
  }

  /**
   * Decodes requests, counts them and answers any bad request
   * @param context where the answer and the close go
   * @param input bytes gathered so far
   * @param out heads and body chunks go here
   */
  protected override decode(
    context: HandlerContext,
    input: ByteBuf,
    out: HttpObject[],
  ): void {
    const onRequest = this.onRequest
    if (onRequest === null) {
      try {
        super.decode(context, input, out)
      } catch (error) {
        if (this.answerBadRequests) this.refuse(context, error)
        throw error
      }

      return
    }

    const start = out.length
    try {
      super.decode(context, input, out)
    } catch (error) {
      this.countRequests(out, start, onRequest)
      if (this.answerBadRequests) this.refuse(context, error)
      throw error
    }

    this.countRequests(out, start, onRequest)
  }

  /**
   * Reports every newly decoded request head
   * @param out decoded HTTP objects
   * @param start first index added during this decode
   * @param onRequest callback notified per request head
   */
  private countRequests(
    out: readonly HttpObject[],
    start: number,
    onRequest: () => void,
  ): void {
    for (let index = start; index < out.length; index++) {
      if (out[index] instanceof HttpRequest) onRequest()
    }
  }

  /**
   * Answers the bad request and hangs up
   * @param context where the answer and the close go
   * @param error what the decoder threw
   */
  private refuse(context: HandlerContext, error: unknown): void {
    if (!context.channel.isActive) return

    try {
      if (this.encoder.idle) this.answer(context, error)
    } catch (failure) {
      context.fireExceptionCaught(failure)
    }

    void context.close()
  }

  /**
   * Sends an empty error response
   * @param context where the bytes go
   * @param error what the decoder threw
   */
  private answer(context: HandlerContext, error: unknown): void {
    const response = new FullHttpResponse(
      error instanceof HttpDecoderError
        ? error.status
        : HttpResponseStatus.BAD_REQUEST,
    )
    response.setContentLength(0)
    response.headers.set('Connection', 'close')

    this.encoder.write(context, response)
    context.flush()
  }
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
   * Validates server codec limits before setup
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
   * Forwards leftover bytes, handy after an upgrade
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
   * Marks the connection idle and starts the single rescheduling timer if needed
   * @param context channel slot to close on expiry
   */
  private armIdle(context: HandlerContext): void {
    this.idleSince = performance.now()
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

      const remaining = this.keepAliveTimeout - (performance.now() - since)
      if (remaining > 1) {
        this.scheduleIdle(Math.ceil(remaining))
        return
      }

      this.idleSince = -1
      this.idleContext = null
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
    if (this.idleTimer === null) return

    clearTimeout(this.idleTimer)
    this.idleTimer = null
  }
}
