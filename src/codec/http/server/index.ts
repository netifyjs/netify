import { DuplexHandlerAdapter } from '../../../channel/handler/duplex/index.ts'
import { HttpDecoderError } from '../decoder/error/index.ts'
import type { HttpDecoderOptions } from '../decoder/object/index.ts'
import { HttpRequestDecoder } from '../decoder/request/index.ts'
import { HttpResponseEncoder } from '../encoder/response/index.ts'
import { FullHttpResponse } from '../message/full/response/index.ts'
import type { HttpObject } from '../message/index.ts'
import { HttpResponseStatus } from '../status/index.ts'
import type { ByteBuf } from '../../../buffer/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'

/**
 * Server codec settings
 */
export type HttpServerCodecOptions = HttpDecoderOptions & {
  /**
   * Answer bad requests before closing, on by default
   */
  readonly answerBadRequests?: boolean
}

/**
 * Request decoder that answers bad requests
 * @class
 */
class RefusingRequestDecoder extends HttpRequestDecoder {
  /**
   * Encoder the error replies go through
   */
  private readonly encoder: HttpResponseEncoder

  /**
   * Shares the codec's encoder
   * @param options size limits for incoming requests
   * @param encoder the codec's outbound half
   */
  public constructor(
    options: HttpDecoderOptions,
    encoder: HttpResponseEncoder,
  ) {
    super(options)

    this.encoder = encoder
  }

  /**
   * Decodes and answers any bad request
   * @param context where the answer and the close go
   * @param input bytes gathered so far
   * @param out heads and body chunks go here
   */
  protected override decode(
    context: HandlerContext,
    input: ByteBuf,
    out: HttpObject[],
  ): void {
    try {
      super.decode(context, input, out)
    } catch (error) {
      void this.refuse(context, error)
      throw error
    }
  }

  /**
   * Answers the bad request and hangs up
   * @param context where the answer and the close go
   * @param error what the decoder threw
   */
  private async refuse(context: HandlerContext, error: unknown): Promise<void> {
    if (!context.channel.isActive) return

    try {
      if (this.encoder.idle) await this.answer(context, error)
      await context.close()
    } catch (failure) {
      await context.fireExceptionCaught(failure)
    }
  }

  /**
   * Sends an empty error response
   * @param context where the bytes go
   * @param error what the decoder threw
   */
  private answer(context: HandlerContext, error: unknown): Promise<void> {
    const response = new FullHttpResponse(
      error instanceof HttpDecoderError
        ? error.status
        : HttpResponseStatus.BAD_REQUEST,
    )
    response.setContentLength(0)
    response.headers.set('Connection', 'close')

    const written = this.encoder.write(context, response)
    void context.flush()
    return written
  }
}

/**
 * Server side HTTP in one handler, requests in and responses out
 * @class
 */
export class HttpServerCodec extends DuplexHandlerAdapter {
  /**
   * Handles everything inbound
   */
  private readonly decoder: HttpRequestDecoder

  /**
   * Handles everything outbound
   */
  private readonly encoder: HttpResponseEncoder

  /**
   * Sets up both halves
   * @param options size limits for incoming requests
   */
  public constructor(options: HttpServerCodecOptions = {}) {
    super()

    this.encoder = new HttpResponseEncoder()
    this.decoder =
      options.answerBadRequests === false
        ? new HttpRequestDecoder(options)
        : new RefusingRequestDecoder(options, this.encoder)
  }

  /**
   * Hands inbound bytes to the request decoder
   * @param context where requests go
   * @param message raw bytes, usually
   */
  public override channelRead(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    return this.decoder.channelRead(context, message)
  }

  /**
   * Lets the decoder finish up when the connection drops
   * @param context the handler's context
   */
  public override channelInactive(context: HandlerContext): Promise<void> {
    return this.decoder.channelInactive(context)
  }

  /**
   * Forwards leftover bytes, handy after an upgrade
   * @param context where the leftovers go
   */
  public handlerRemoved(context: HandlerContext): Promise<void> {
    return this.decoder.handlerRemoved(context)
  }

  /**
   * Hands outbound responses to the encoder
   * @param context where the bytes go
   * @param message a response head, body chunk or full response
   */
  public override write(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    return this.encoder.write(context, message)
  }

  /**
   * Writes a full response straight into the outbound buffer when it can
   * @param context where the write is going
   * @param message the response
   */
  public writeSync(context: HandlerContext, message: unknown): boolean {
    return context.writesToSocket && this.encoder.stage(context, message)
  }
}
