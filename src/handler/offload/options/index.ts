import type { Transferable } from 'node:worker_threads'

import type { WorkerPool } from '../../../worker/pool/manager/index.ts'

/**
 * Settings for handing work to a pool
 */
export type OffloadOptions<I, O> = {
  /**
   * The worker threads that do the work
   */
  readonly pool: WorkerPool<I, O>

  /**
   * Picks the messages worth sending off, the rest pass straight through
   * @param message whatever came in
   */
  readonly accepts: (message: unknown) => message is I

  /**
   * Jobs one connection can have running before reads pause, 16 by default
   */
  readonly maxInFlight?: number

  /**
   * Picks the buffers to move to the thread rather than copy
   * @param message a job's input
   */
  readonly transfer?: (message: I) => readonly Transferable[]
}
