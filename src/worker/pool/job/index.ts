import type { RuntimeTimeout } from '../../../runtime/types/index.ts'

/**
 * A job waiting on a worker
 */
export type ActiveJob<O> = {
  /**
   * Settles the caller's promise
   */
  readonly result: PromiseWithResolvers<O>

  /**
   * Which worker has it
   */
  readonly worker: number

  /**
   * Gives up on the thread, or null
   */
  readonly timer: RuntimeTimeout | null
}
