/**
 * Handle to a spawned worker thread
 */
export type RuntimeThread = {
  /**
   * Posts a structured message to the thread
   * @param message payload to deliver
   * @param transfer optional transferable objects
   */
  postMessage(message: unknown, transfer?: readonly unknown[]): void

  /**
   * Stops the worker thread
   */
  terminate(): Promise<void> | void

  /**
   * Lets the process exit while the thread runs
   */
  unref(): void

  /**
   * Registers a listener for messages from the thread
   * @param listener receives each posted message
   */
  onMessage(listener: (message: unknown) => void): void

  /**
   * Registers a listener for uncaught thread errors
   * @param listener receives the error
   */
  onError(listener: (error: unknown) => void): void

  /**
   * Registers a listener for thread exit
   * @param listener thread exit callback
   */
  onClose(listener: () => void): void
}
