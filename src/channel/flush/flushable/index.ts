/**
 * Something with written bytes that a later flush sends
 */
export type Flushable = {
  /**
   * Sends everything that was asked to go out
   */
  send(): void
}
