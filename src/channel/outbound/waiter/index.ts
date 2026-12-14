/**
 * Someone waiting for the socket to take a certain number of bytes
 */
export type FlushWaiter = {
  /**
   * Total written bytes that settle it
   */
  readonly target: number

  /**
   * The promise handed out
   */
  readonly result: PromiseWithResolvers<undefined>
}
