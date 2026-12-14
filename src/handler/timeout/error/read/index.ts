/**
 * Thrown down the pipeline after the peer goes quiet for too long
 * @class
 */
export class ReadTimeoutError extends Error {
  /**
   * Fixed message and name, nothing to configure
   */
  public constructor() {
    super('Read timed out')

    this.name = 'ReadTimeoutError'
  }
}
