import { BinaryCodec } from '../binary/index.ts'
import { DecoderError } from '../../error/decoder/index.ts'

/**
 * Packer shape needed by MessagePackCodec
 */
export type MessagePacker = {
  /**
   * Turns a value into MessagePack bytes
   * @param value anything MessagePack can hold
   */
  pack(value: never): Uint8Array

  /**
   * Reads a value back
   * @param bytes one encoded value
   */
  unpack(bytes: Uint8Array): unknown
}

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
