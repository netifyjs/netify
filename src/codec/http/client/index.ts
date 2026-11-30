import { DuplexHandlerAdapter } from '../../../channel/handler/duplex/index.ts'
import type { HttpDecoderOptions } from '../decoder/object/index.ts'
import { HttpResponseDecoder } from '../decoder/response/index.ts'
import { HttpRequestEncoder } from '../encoder/request/index.ts'
import type { HttpMessage } from '../message/head/index.ts'
import { HttpRequest } from '../message/request/index.ts'
import { HttpResponse } from '../message/response/index.ts'
import { HttpMethod } from '../method/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'

/**
 * Response decoder that tracks requests in flight, so HEAD replies aren't read as having a body
 * @class
 */
class AnsweringResponseDecoder extends HttpResponseDecoder {
  /**
   * Shared with the codec, oldest request first
   */
  private readonly methods: HttpMethod[]

  /**
   * Sets up the decoder with the codec's queue
   * @param options size limits for incoming responses
   * @param methods queue the codec pushes to on each write
   */
  public constructor(options: HttpDecoderOptions, methods: HttpMethod[]) {
    super(options)

    this.methods = methods
  }

  /**
   * Interim 1xx replies don't use up a request, anything else pops one
   * @param message head that has come in
   */
  protected override isContentAlwaysEmpty(message: HttpMessage): boolean {
    if (!(message instanceof HttpResponse)) return false
    const interim =
      message.status.isInformational && message.status.code !== 101
    if (interim) return true

    const method = this.methods.shift()
    return method === HttpMethod.HEAD || super.isContentAlwaysEmpty(message)
  }
}

/**
 * Client side HTTP in one handler, requests out and responses in
 * @class
 */
export class HttpClientCodec extends DuplexHandlerAdapter {
  /**
   * Methods of requests sent but not answered yet
   */
  private readonly methods: HttpMethod[]

  /**
   * Handles everything inbound
   */
  private readonly decoder: HttpResponseDecoder

  /**
   * Handles everything outbound
   */
  private readonly encoder: HttpRequestEncoder

  /**
   * Sets up both halves with a shared request queue
   * @param options size limits for incoming responses
   */
  public constructor(options: HttpDecoderOptions = {}) {
    super()

    this.methods = []
    this.decoder = new AnsweringResponseDecoder(options, this.methods)
    this.encoder = new HttpRequestEncoder()
  }

  /**
   * Hands inbound bytes to the response decoder
   * @param context where responses go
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
   * Notes the method of each request, then encodes it
   * @param context where the bytes go
   * @param message a request head, body chunk or full request
   */
  public override write(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    if (message instanceof HttpRequest) this.methods.push(message.method)

    return this.encoder.write(context, message)
  }
}
