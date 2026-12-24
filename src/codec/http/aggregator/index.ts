import { InboundHandlerAdapter } from '../../../channel/handler/inbound/index.ts'
import { ByteBuf } from '../../../buffer/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'
import { DecoderError } from '../../../error/index.ts'
import type { HttpHeaders } from '../headers/index.ts'
import { HeaderSyntax } from '../headers/syntax/index.ts'
import { HttpContent } from '../message/content/index.ts'
import { FullHttpRequest } from '../message/full/request/index.ts'
import { FullHttpResponse } from '../message/full/response/index.ts'
import type { FullHttpMessage } from '../message/full/index.ts'
import { HttpMessage } from '../message/head/index.ts'
import { LastHttpContent } from '../message/last/index.ts'
import { HttpRequest } from '../message/request/index.ts'
import { HttpResponse } from '../message/response/index.ts'
import { HttpResponseStatus } from '../status/index.ts'

/**
 * Buffers a head and its body chunks into one FullHttpRequest or FullHttpResponse
 * @class
 */
export class HttpObjectAggregator extends InboundHandlerAdapter {
  /**
   * Most a declared length reserves up front
   */
  public static readonly initialCapacity: number = 64 * 1024

  /**
   * Body size cap in bytes
   */
  private readonly maxContentLength: number

  /**
   * Head whose body is being collected, or null
   */
  private message: HttpMessage | null

  /**
   * Body so far, or null
   */
  private content: ByteBuf | null

  /**
   * Body size from the head
   */
  private expected: number

  /**
   * Set while skipping the rest of a body that was too big
   */
  private discarding: boolean

  /**
   * Already sent a 413
   */
  private refused: boolean

  /**
   * Sets up an aggregator with a body size cap
   * @param maxContentLength bodies past this many bytes get a 413
   */
  public constructor(maxContentLength: number) {
    super()

    if (!Number.isInteger(maxContentLength) || maxContentLength < 0) {
      throw new RangeError('Content length is invalid')
    }

    this.maxContentLength = maxContentLength
    this.message = null
    this.content = null
    this.expected = 0
    this.discarding = false
    this.refused = false
  }

  /**
   * Collects heads and chunks into full messages
   * @param context where full messages go
   * @param message whatever the decoder produced
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    if (this.refused) return
    if (
      message instanceof FullHttpRequest ||
      message instanceof FullHttpResponse
    ) {
      context.fireChannelRead(message)
      return
    }

    if (message instanceof HttpMessage) {
      this.begin(context, message)
      return
    }

    if (message instanceof HttpContent) {
      this.append(context, message)
      return
    }

    context.fireChannelRead(message)
  }

  /**
   * Throws away a half built message after the connection drops
   * @param context the handler's context
   */
  public override channelInactive(context: HandlerContext): void {
    this.message = null
    this.content = null

    context.fireChannelInactive()
  }

  /**
   * Starts a new message, answering Expect 100-continue and refusing oversized ones early
   * @param context used for 100 Continue and 413 replies
   * @param message head that has arrived
   */
  private begin(context: HandlerContext, message: HttpMessage): void {
    this.discarding = false
    this.message = null

    const length = message.headers.hasContentLength
      ? message.contentLength()
      : null
    if (length !== null && length > this.maxContentLength) {
      this.oversized(context, message, true)
      return
    }

    if (
      message instanceof HttpRequest &&
      message.headers.hasExpect &&
      this.expectsContinue(message)
    ) {
      message.headers.remove('expect')
      context.writeAndFlush(new FullHttpResponse(HttpResponseStatus.CONTINUE))
    }

    this.message = message
    this.content = null
    this.expected = length ?? 0
  }

  /**
   * Adds a chunk and fires the full message once the last one lands
   * @param context where the full message goes
   * @param content next piece of the body
   */
  private append(context: HandlerContext, content: HttpContent): void {
    const last = content instanceof LastHttpContent
    if (this.discarding) {
      this.discarding = !last
      return
    }

    const message = this.message
    if (message === null) {
      context.fireChannelRead(content)
      return
    }

    const size =
      (this.content?.readableBytes ?? 0) + content.content.readableBytes
    if (size > this.maxContentLength) {
      this.message = null
      this.oversized(context, message, !last)
      return
    }

    if (this.content === null && last) {
      const full = this.complete(message, content.content, content.rawTrailers)
      this.message = null
      context.fireChannelRead(full)
      return
    }

    if (content.content.isReadable()) {
      this.content ??= ByteBuf.allocate(
        Math.max(
          size,
          Math.min(
            this.expected,
            HttpObjectAggregator.initialCapacity,
            this.maxContentLength,
          ),
        ),
        this.maxContentLength,
      )
      this.content.writeBytes(content.content)
    }

    if (!last) return

    const full = this.complete(
      message,
      this.content ?? ByteBuf.allocate(0),
      content.rawTrailers,
    )
    this.message = null
    this.content = null
    context.fireChannelRead(full)
  }

  /**
   * Puts the full message together, swapping chunked encoding for a Content-Length
   * @param message head the body belongs to
   * @param content the whole body
   * @param trailers from the last chunk, or null
   */
  private complete(
    message: HttpMessage,
    content: ByteBuf,
    trailers: HttpHeaders | null,
  ): FullHttpMessage {
    const full =
      message instanceof HttpResponse
        ? new FullHttpResponse(
            message.status,
            content,
            message.version,
            message.headers,
            trailers ?? undefined,
          )
        : HttpObjectAggregator.completeRequest(message, content, trailers)

    if (full.headers.hasTransferEncoding && full.isChunked()) {
      full.headers.remove('transfer-encoding')
    }

    if (!full.headers.hasContentLength) {
      if (content.readableBytes === 0) {
        full.headers.appendParsed(
          'content-length',
          'Content-Length',
          '0',
          true,
          HeaderSyntax.bitContentLength,
        )
      } else {
        full.setContentLength(content.readableBytes)
      }
    }

    return full
  }

  /**
   * Request half of complete
   * @param message should be a request head
   * @param content the whole body
   * @param trailers from the last chunk, or null
   */
  private static completeRequest(
    message: HttpMessage,
    content: ByteBuf,
    trailers: HttpHeaders | null,
  ): FullHttpRequest {
    if (!(message instanceof HttpRequest)) {
      throw new DecoderError('Message is unsupported')
    }

    return new FullHttpRequest(
      message.method,
      message.uri,
      content,
      message.version,
      message.headers,
      trailers ?? undefined,
    )
  }

  /**
   * True for an HTTP/1.1 request with Expect 100-continue
   * @param request head to check
   */
  private expectsContinue(request: HttpRequest): boolean {
    return (
      request.version.keepAliveDefault &&
      request.headers.hasToken('expect', '100-continue')
    )
  }

  /**
   * Sends 413 and closes for requests, throws for responses
   * @param context where the 413 goes
   * @param message head of the oversized message
   * @param discard true if more body chunks are still on the way
   */
  private oversized(
    context: HandlerContext,
    message: HttpMessage,
    discard: boolean,
  ): void {
    this.discarding = discard
    this.content = null
    if (!(message instanceof HttpRequest)) {
      throw new DecoderError('Content is too large')
    }

    this.refused = true

    const response = new FullHttpResponse(
      HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE,
    )
    response.setContentLength(0)
    response.headers.set('Connection', 'close')
    context.writeAndFlush(response)
    void context.close()
  }
}
