import { DecoderError } from '../../../../error/index.ts'
import type { HttpResponseStatus } from '../../status/index.ts'

/**
 * Decoder error with its own status
 * @class
 */
export class HttpDecoderError extends DecoderError {
  /**
   * Status to reply with
   */
  public readonly status: HttpResponseStatus

  /**
   * Pairs a message with a status
   * @param message what went wrong
   * @param status what the server sends back
   * @param options underlying cause
   */
  public constructor(
    message: string,
    status: HttpResponseStatus,
    options?: ErrorOptions,
  ) {
    super(message, options)

    this.name = 'HttpDecoderError'
    this.status = status
  }
}
