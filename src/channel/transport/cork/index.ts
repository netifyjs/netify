import type { Transport } from '../contract/index.ts'

/**
 * Transport guaranteed to expose cork and uncork
 */
export type CorkTransport = Transport & {
  /**
   * Buffers subsequent writes into one syscall batch
   */
  cork(): void

  /**
   * Flushes a buffered batch of writes
   */
  uncork(): void
}
