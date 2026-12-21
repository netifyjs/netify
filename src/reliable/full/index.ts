/**
 * Thrown once a lane has more waiting to go out than it may hold
 * @class
 */
export class SendQueueFullError extends RangeError {
  /**
   * Fixed message and name, nothing to configure
   */
  public constructor() {
    super('Send queue is full')

    this.name = 'SendQueueFullError'
  }
}
