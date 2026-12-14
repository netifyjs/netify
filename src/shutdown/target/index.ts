import type { DrainOptions } from '../../bootstrap/listener/drain/index.ts'

/**
 * Anything that can drain or close during shutdown
 */
export type ShutdownTarget = {
  /**
   * Stops accepting new work and waits for open work to finish
   * @param options drain timeout and abort signal
   */
  drain?(options?: DrainOptions): Promise<void>

  /**
   * Closes the resource
   */
  close(): Promise<void>
}
