/**
 * Thrown for an opening handshake that goes wrong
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
