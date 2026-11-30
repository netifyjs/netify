import type { Pipeline } from '../../../channel/pipeline/index.ts'
import { HttpObjectAggregator } from '../../http/aggregator/index.ts'
import { HttpClientCodec } from '../../http/client/index.ts'
import { HttpObjectDecoder } from '../../http/decoder/object/index.ts'
import { HttpObjectEncoder } from '../../http/encoder/object/index.ts'
import { HttpServerCodec } from '../../http/server/index.ts'
import type { WebSocketFrameDecoder } from '../decoder/index.ts'
import type { WebSocketFrameEncoder } from '../encoder/index.ts'
import { HandshakeError } from '../error/index.ts'
import type { ChannelHandler } from '../../../channel/handler/index.ts'

/**
 * Swaps the HTTP handlers in a pipeline for WebSocket frame codecs
 * @class
 */
export class WebSocketUpgrade {
  /**
   * Pipeline name for the frame decoder
   */
  public static readonly decoderName: string = 'wsdecoder'

  /**
   * Pipeline name for the frame encoder
   */
  public static readonly encoderName: string = 'wsencoder'

  /**
   * Pipeline being upgraded
   */
  private readonly pipeline: Pipeline

  /**
   * HTTP decoder we're keeping until release, or null
   */
  private anchor: string | null

  /**
   * Sets up an upgrade for this pipeline
   * @param pipeline the channel's pipeline
   */
  public constructor(pipeline: Pipeline) {
    this.pipeline = pipeline
    this.anchor = null
  }

  /**
   * True for the HTTP codecs and decoders
   * @param handler handler to check
   */
  private static decodes(handler: ChannelHandler | null): boolean {
    return (
      handler instanceof HttpServerCodec ||
      handler instanceof HttpClientCodec ||
      handler instanceof HttpObjectDecoder
    )
  }

  /**
   * True for HTTP handlers we can drop straight away
   * @param handler handler to check
   */
  private static isDisposable(handler: ChannelHandler | null): boolean {
    return (
      handler instanceof HttpObjectAggregator ||
      handler instanceof HttpObjectEncoder
    )
  }

  /**
   * Puts the frame codecs either side of the HTTP decoder and drops the other HTTP handlers
   * @param decoder goes after the HTTP decoder
   * @param encoder goes before the HTTP decoder
   */
  public install(
    decoder: WebSocketFrameDecoder,
    encoder: WebSocketFrameEncoder,
  ): void {
    const names = this.pipeline.names()
    const anchor = names.find((name: string): boolean =>
      WebSocketUpgrade.decodes(this.pipeline.get<ChannelHandler>(name)),
    )
    if (anchor === undefined) throw new HandshakeError('Codec is missing')

    for (const name of names) {
      if (
        WebSocketUpgrade.isDisposable(this.pipeline.get<ChannelHandler>(name))
      ) {
        this.pipeline.remove<ChannelHandler>(name)
      }
    }

    this.pipeline.addBefore<WebSocketFrameEncoder>(
      anchor,
      WebSocketUpgrade.encoderName,
      encoder,
    )
    this.pipeline.addAfter<WebSocketFrameDecoder>(
      anchor,
      WebSocketUpgrade.decoderName,
      decoder,
    )
    this.anchor = anchor
  }

  /**
   * Drops the HTTP decoder so any bytes it held land in the frame decoder
   */
  public async release(): Promise<void> {
    const anchor = this.anchor
    if (anchor === null) return
    this.anchor = null

    this.pipeline.remove<ChannelHandler>(anchor)
    await this.pipeline.settle()
  }
}
