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
