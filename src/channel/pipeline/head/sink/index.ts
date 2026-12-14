/**
 * Where the head hands what reaches it
 */
export type Sink = {
  /**
   * Queues a message for the socket
   * @param message bytes or something the outbound side knows
   */
  write(message: unknown): void

  /**
   * Asks for what was queued to go out
   */
  flush(): void

  /**
   * Starts closing the connection
   */
  close(): void
}
