import { InboundHandlerAdapter } from '../../../channel/handler/inbound/index.ts'
import { resolved } from '../../../channel/resolved/index.ts'
import { ByteBuf } from '../../../buffer/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'
import { DecoderError } from '../../error/index.ts'
import type { HttpHeaders } from '../headers/index.ts'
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
   * Body size cap in bytes
   */
  private readonly maxContentLength: number

  /**
   * Head we're collecting a body for, or null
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
  public override channelRead(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    if (this.refused) return resolved
    if (
      message instanceof FullHttpRequest ||
      message instanceof FullHttpResponse
    ) {
      return context.fireChannelRead(message)
    }
    if (message instanceof HttpMessage) return this.begin(context, message)
    if (message instanceof HttpContent) return this.append(context, message)

    return context.fireChannelRead(message)
  }

  /**
   * Throws away a half built message when the connection drops
   * @param context the handler's context
   */
  public override channelInactive(context: HandlerContext): Promise<void> {
    this.message = null
    this.content = null

    return context.fireChannelInactive()
  }

  /**
   * Starts a new message, answering Expect 100-continue and refusing oversized ones early
   * @param context used for 100 Continue and 413 replies
   * @param message head that has arrived
   */
  private begin(context: HandlerContext, message: HttpMessage): Promise<void> {
    this.discarding = false
    this.message = null

    const length = message.contentLength()
    if (length !== null && length > this.maxContentLength) {
      return this.oversized(context, message, true)
    }

    if (message instanceof HttpRequest && this.expectsContinue(message)) {
      message.headers.remove('expect')
      context.writeAndFlushSync(
        new FullHttpResponse(HttpResponseStatus.CONTINUE),
      )
    }

    this.message = message
    this.content = null
    this.expected = length ?? 0
    return resolved
  }

  /**
   * Adds a chunk and fires the full message once the last one lands
   * @param context where the full message goes
   * @param content next piece of the body
   */
  private append(context: HandlerContext, content: HttpContent): Promise<void> {
    const last = content instanceof LastHttpContent
    if (this.discarding) {
      this.discarding = !last
      return resolved
    }

    const message = this.message
    if (message === null) return context.fireChannelRead(content)
    const size =
      (this.content?.readableBytes ?? 0) + content.content.readableBytes
    if (size > this.maxContentLength) {
      this.message = null
      return this.oversized(context, message, !last)
    }

    if (content.content.isReadable()) {
      this.content ??= ByteBuf.allocate(Math.max(this.expected, size))
      this.content.writeBytes(content.content)
    }

    if (!(content instanceof LastHttpContent)) return resolved

    const full = this.complete(
      message,
      this.content ?? ByteBuf.allocate(0),
      content.trailers,
    )
    this.message = null
    this.content = null
    return context.fireChannelRead(full)
  }

  /**
   * Puts the full message together, swapping chunked encoding for a Content-Length
   * @param message head we've been collecting for
   * @param content the whole body
   * @param trailers from the last chunk
   */
  private complete(
    message: HttpMessage,
    content: ByteBuf,
    trailers: HttpHeaders,
  ): FullHttpMessage {
    const full =
      message instanceof HttpResponse
        ? new FullHttpResponse(
            message.status,
            content,
            message.version,
            message.headers,
            trailers,
          )
        : HttpObjectAggregator.completeRequest(message, content, trailers)

    if (full.headers.has('transfer-encoding') && full.isChunked()) {
      full.headers.remove('transfer-encoding')
    }

    if (!full.headers.has('content-length')) {
      full.setContentLength(content.readableBytes)
    }

    return full
  }

  /**
   * Request half of complete
   * @param message should be a request head
   * @param content the whole body
   * @param trailers from the last chunk
   */
  private static completeRequest(
    message: HttpMessage,
    content: ByteBuf,
    trailers: HttpHeaders,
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
      trailers,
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
  private async oversized(
    context: HandlerContext,
    message: HttpMessage,
    discard: boolean,
  ): Promise<void> {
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
    await context.writeAndFlush(response)
    await context.close()
  }
}
