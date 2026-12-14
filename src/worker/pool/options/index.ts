/**
 * Settings for a pool of worker threads
 */
export type WorkerPoolOptions = {
  /**
   * Script each worker runs, it should start a WorkerService
   */
  readonly script: string | URL

  /**
   * How many threads to start, one per core by default
   */
  readonly workers?: number

  /**
   * Jobs the pool holds at once, running or waiting, extras fail straight away
   */
  readonly maxQueued?: number

  /**
   * Milliseconds a thread gets for each job it's handed before it's replaced, off by default
   */
  readonly jobTimeout?: number
}
