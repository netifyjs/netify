import { ByteBuf } from '../../buffer/index.ts'
import type { HandlerContext } from '../../channel/context/index.ts'
import { DuplexHandlerAdapter } from '../../channel/handler/duplex/index.ts'
import { DecoderError, EncoderError } from '../error/index.ts'

/**
 * How to turn your messages into bytes and back
 */
export type BinaryCodecOptions<T> = {
  /**
   * Turns a message into bytes, FlatBuffers builders and the like go here
   * @param message what's being sent
   */
  readonly encode: (message: T) => Uint8Array

  /**
   * Turns one whole frame back into a message, the bytes are a view so copy before keeping them
   * @param bytes one frame
   */
  readonly decode: (bytes: Uint8Array) => T

  /**
   * Picks the outbound messages this codec encodes, others pass straight through
   * @param message whatever is being written
   */
  readonly accepts: (message: unknown) => message is T
}

/**
 * Encodes and decodes whole frames with any binary format, put a framer in front of it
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
   * Which writes are ours
   */
  private readonly takes: (message: unknown) => message is T

  /**
   * Wraps your encode and decode functions
   * @param options encode, decode and accepts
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
   * Encodes its own messages and lets everything else through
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
