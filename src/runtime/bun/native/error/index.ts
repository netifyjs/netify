/**
 * Structural shape of an error event from a Bun worker
 */
export type BunWorkerErrorEvent = {
  /**
   * Thrown error, if present
   */
  readonly error?: unknown

  /**
   * Fallback error message
   */
  readonly message: string
}
