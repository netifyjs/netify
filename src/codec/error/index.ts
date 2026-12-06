/**
 * Thrown for inbound bytes that can't be turned into a message
 * @class
 */
export class DecoderError extends Error {
  /**
   * Builds a decoding error
   * @param message short description of what went wrong
   * @param options usually carries the underlying cause
   */
  public constructor(message: string, options?: ErrorOptions) {
    super(message, options)

    this.name = 'DecoderError'
  }
}

/**
 * Thrown for an outbound message that can't be encoded
 * @class
 */
export class EncoderError extends Error {
  /**
   * Builds an encoding error
   * @param message short description of what went wrong
   * @param options usually carries the underlying cause
   */
  public constructor(message: string, options?: ErrorOptions) {
    super(message, options)

    this.name = 'EncoderError'
  }
}
