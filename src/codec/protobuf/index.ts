import { DecoderError } from '../error/index.ts'
import { BinaryCodec } from '../binary/index.ts'

/**
 * The part of a protobufjs Type, or a pbjs generated class, that the codec needs
 */
export type ProtobufType = {
  /**
   * Starts encoding a message
   * @param message the message object
   */
  encode(message: never): {
    /**
     * Ends encoding and gives the bytes
     */
    finish(): Uint8Array
  }

  /**
   * Reads a message from bytes
   * @param bytes one encoded message
   */
  decode(bytes: Uint8Array): unknown
}

/**
 * Protocol Buffers over netify, works with protobufjs and its generated code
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
       * protobufjs builds a writer, finish gives the bytes
       * @param message what's being sent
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
       * Which writes are ours
       */
      accepts,
    })
  }
}
