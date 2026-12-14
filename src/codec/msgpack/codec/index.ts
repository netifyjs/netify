import { BinaryCodec } from '../../binary/codec/index.ts'
import { DecoderError } from '../../error/decoder/index.ts'
import type { MessagePacker } from '../packer/index.ts'

/**
 * MessagePack framing codec
 * @class
 */
export class MessagePackCodec<T> extends BinaryCodec<T> {
  /**
   * Builds the codec around a packer
   * @param packer MessagePack encoder and decoder
   * @param accepts picks the outbound messages to encode
   * @param valid checks what comes off the wire, accepts by default
   */
  public constructor(
    packer: MessagePacker,
    accepts: (message: unknown) => message is T,
    valid: (value: unknown) => value is T = accepts,
  ) {
    super({
      /**
       * Packs the whole message
       * @param message outbound payload
       */
      encode: (message: T): Uint8Array => packer.pack(message as never),
      /**
       * Unpacks straight off the frame and checks the shape
       * @param bytes one frame
       */
      decode: (bytes: Uint8Array): T => {
        const value = packer.unpack(bytes)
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
