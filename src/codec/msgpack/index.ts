import { BinaryCodec } from '../binary/index.ts'

/**
 * The part of a msgpackr Packr, or a similar packer, that the codec needs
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
 * MessagePack over netify, msgpackr's Packr with records on is the fast choice
 * @class
 */
export class MessagePackCodec<T> extends BinaryCodec<T> {
  /**
   * Builds the codec around a packer
   * @param packer usually new Packr({ useRecords: true })
   * @param accepts picks the outbound messages to encode
   */
  public constructor(
    packer: MessagePacker,
    accepts: (message: unknown) => message is T,
  ) {
    super({
      /**
       * Packs the whole message
       * @param message what's being sent
       */
      encode: (message: T): Uint8Array => packer.pack(message as never),
      /**
       * Unpacks straight off the frame, trusting the type you gave the codec
       * @param bytes one frame
       */
      decode: (bytes: Uint8Array): T => packer.unpack(bytes) as T,
      /**
       * Which writes are ours
       */
      accepts,
    })
  }
}
