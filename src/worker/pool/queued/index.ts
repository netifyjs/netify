import type { Transferable } from 'node:worker_threads'

import type { WorkerRequest } from '../request/index.ts'

/**
 * A job that hasn't reached a thread yet
 */
export type QueuedJob<I, O> = {
  /**
   * What the thread will be sent
   */
  readonly request: WorkerRequest<I>

  /**
   * Buffers to move rather than copy
   */
  readonly transfer: readonly Transferable[]

  /**
   * Settles the caller's promise
   */
  readonly result: PromiseWithResolvers<O>
}
