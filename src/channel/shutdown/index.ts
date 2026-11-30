/**
 * Fired on every channel when its server starts a graceful shutdown
 * @class
 */
export class ShutdownEvent {
  /**
   * When open channels get closed, in Date.now milliseconds
   */
  public readonly deadline: number

  /**
   * Sets the deadline
   * @param deadline when open channels get closed
   */
  public constructor(deadline: number) {
    this.deadline = deadline
  }

  /**
   * Milliseconds left before the deadline
   */
  public get remaining(): number {
    return Math.max(0, this.deadline - Date.now())
  }
}
