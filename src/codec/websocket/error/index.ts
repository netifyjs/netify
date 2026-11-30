import { DecoderError } from '../../error/index.ts'

/**
 * Thrown when a peer's frame breaks the protocol
 * @class
 */
export class CorruptedFrameError extends DecoderError {
  /**
   * Close code we should send back before hanging up
   */
  public readonly status: number

  /**
   * Builds the error with the close code to reply with
   * @param message short description of the problem
   * @param status close code, such as 1002
   * @param options usually carries the underlying cause
   */
  public constructor(message: string, status: number, options?: ErrorOptions) {
    super(message, options)

    this.name = 'CorruptedFrameError'
    this.status = status
  }
}

/**
 * Thrown when the opening handshake goes wrong
 * @class
 */
export class HandshakeError extends Error {
  /**
   * Builds a handshake error
   * @param message short description of the problem
   * @param options usually carries the underlying cause
   */
  public constructor(message: string, options?: ErrorOptions) {
    super(message, options)

    this.name = 'HandshakeError'
  }
}
