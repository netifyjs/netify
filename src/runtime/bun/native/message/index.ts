/**
 * Structural shape of a message event from a Bun worker
 */
export type BunWorkerMessageEvent = {
  /**
   * Delivered message payload
   */
  readonly data: unknown
}
