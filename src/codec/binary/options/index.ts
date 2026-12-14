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
