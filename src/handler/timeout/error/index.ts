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

/**
 * Thrown down the pipeline for a write that hangs past its deadline
 * @class
 */
export class WriteTimeoutError extends Error {
  /**
   * Same deal as the read one, fixed message and name
   */
  public constructor() {
    super('Write timed out')

    this.name = 'WriteTimeoutError'
  }
}
