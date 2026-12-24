import { DecoderError } from '../../../../error/decoder/index.ts'

/**
 * Thrown for a peer frame that breaks the protocol
 * @class
 */
export class CorruptedFrameError extends DecoderError {
  /**
   * Close code to send back before hanging up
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
