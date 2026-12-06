/**
 * Fired on every channel of a server that's shutting down gracefully
 * @class
 */
export class ShutdownEvent {
  /**
   * When open channels get closed, in Date.now milliseconds
   */
  public readonly deadline: number

  /**
   * Sets the deadline
   * @param deadline time open channels get closed at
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
