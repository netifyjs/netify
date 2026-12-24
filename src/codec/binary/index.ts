import { ByteBuf } from '../../buffer/index.ts'
import type { HandlerContext } from '../../channel/context/index.ts'
import { DuplexHandlerAdapter } from '../../channel/handler/duplex/index.ts'
import { DecoderError } from '../../error/decoder/index.ts'
import { EncoderError } from '../../error/encoder/index.ts'

/**
 * How to turn messages into bytes and back
 */
export type BinaryCodecOptions<T> = {
  /**
   * Turns a message into bytes
   * @param message outbound payload
   */
  readonly encode: (message: T) => Uint8Array

  /**
   * Turns one whole frame back into a message
   * @param bytes one frame
   */
  readonly decode: (bytes: Uint8Array) => T

  /**
   * Picks the outbound messages this codec encodes
   * @param message whatever is being written
   */
  readonly accepts: (message: unknown) => message is T
}

/**
 * Encodes and decodes whole frames with any binary format
 * @class
 */
export class BinaryCodec<T> extends DuplexHandlerAdapter {
  /**
   * Message to bytes
   */
  private readonly encoder: (message: T) => Uint8Array

  /**
   * Bytes to message
   */
  private readonly decoder: (bytes: Uint8Array) => T

  /**
   * Picks outbound messages to encode
   */
  private readonly takes: (message: unknown) => message is T

  /**
   * Wraps encode and decode callbacks
   * @param options encode, decode and accepts callbacks
   */
  public constructor(options: BinaryCodecOptions<T>) {
    super()

    this.encoder = options.encode
    this.decoder = options.decode
    this.takes = options.accepts
  }

  /**
   * Decodes a frame without copying it first
   * @param context where messages go
   * @param message a frame from the framer
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    if (!(message instanceof ByteBuf)) {
      context.fireChannelRead(message)
      return
    }

    let decoded: T
    try {
      decoded = this.decoder(message.toUint8Array())
    } catch (cause) {
      throw new DecoderError('Decoding failed', { cause })
    }

    context.fireChannelRead(decoded)
  }

  /**
   * Encodes matching messages and forwards the rest
   * @param context where bytes go
   * @param message whatever is being written
   */
  public override write(context: HandlerContext, message: unknown): void {
    if (!this.takes(message)) {
      context.write(message)
      return
    }

    let bytes: Uint8Array
    try {
      bytes = this.encoder(message)
    } catch (cause) {
      throw new EncoderError('Encoding failed', { cause })
    }

    context.write(bytes)
  }
}
