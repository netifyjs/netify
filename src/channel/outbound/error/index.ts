/**
 * Thrown when a connection has more waiting to go out than it may hold
 * @class
 */
export class QueueFullError extends Error {
  /**
   * Fixed message and name, nothing to configure
   */
  public constructor() {
    super('Write queue is full')

    this.name = 'QueueFullError'
  }
}
