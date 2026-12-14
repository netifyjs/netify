import { BinaryCodec } from '../../binary/codec/index.ts'
import { DecoderError } from '../../error/decoder/index.ts'
import type { ProtobufType } from '../type/index.ts'

/**
 * Protocol Buffers framing codec
 * @class
 */
export class ProtobufCodec<T> extends BinaryCodec<T> {
  /**
   * Builds the codec around a message type
   * @param type protobufjs Type or generated class
   * @param accepts picks the outbound messages to encode
   * @param valid checks what comes off the wire, accepts by default
   */
  public constructor(
    type: ProtobufType,
    accepts: (message: unknown) => message is T,
    valid: (value: unknown) => value is T = accepts,
  ) {
    super({
      /**
       * Encodes a message into bytes
       * @param message outbound payload
       */
      encode: (message: T): Uint8Array =>
        type.encode(message as never).finish(),
      /**
       * Decodes straight off the frame and checks the shape
       * @param bytes one frame
       */
      decode: (bytes: Uint8Array): T => {
        const value = type.decode(bytes)
        if (!valid(value)) throw new DecoderError('Message is malformed')

        return value
      },
      /**
       * Picks outbound messages to encode
       */
      accepts,
    })
  }
}
