import type { ByteBuf } from '../../../../buffer/index.ts'
import type { HandlerContext } from '../../../../channel/context/index.ts'
import { HttpDecoderError } from '../../decoder/error/index.ts'
import type { HttpDecoderOptions } from '../../decoder/object/options/index.ts'
import { HttpRequestDecoder } from '../../decoder/request/index.ts'
import type { HttpResponseEncoder } from '../../encoder/response/index.ts'
import { FullHttpResponse } from '../../message/full/response/index.ts'
import type { HttpObject } from '../../message/object/index.ts'
import { HttpRequest } from '../../message/request/index.ts'
import { HttpResponseStatus } from '../../status/index.ts'

/**
 * Request decoder that counts decoded requests and optionally answers bad ones
 * @class
 */
export class ServerRequestDecoder extends HttpRequestDecoder {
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
