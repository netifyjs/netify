/**
 * Message channel available inside a worker thread
 */
export type RuntimeWorkerChannel = {
  /**
   * Posts a message back to the parent thread
   * @param message payload to send
   * @param transfer optional transferable objects
   */
  postMessage(message: unknown, transfer?: readonly unknown[]): void

  /**
   * Registers a listener for messages from the parent thread
   * @param listener receives each posted message
   */
  onMessage(listener: (message: unknown) => void): void
}
