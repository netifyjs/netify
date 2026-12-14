import type { Logger } from '../../../logger/index.ts'

/**
 * Settings for a group of server threads
 */
export type WorkerGroupOptions = {
  /**
   * Script each thread runs, usually a server binding with reusePort
   */
  readonly script: string | URL

  /**
   * How many threads, one per core by default
   */
  readonly workers?: number

  /**
   * Memory every thread can see, handed over as each one starts
   */
  readonly shared?: SharedArrayBuffer

  /**
   * Extra environment variables for each thread
   */
  readonly env?: Readonly<Record<string, string>>

  /**
   * Extra arguments passed into each thread
   */
  readonly argv?: readonly string[]

  /**
   * Restarts dead threads
   */
  readonly restart?: boolean

  /**
   * Milliseconds a stopping thread gets
   */
  readonly stopTimeout?: number

  /**
   * Told about dead threads
   */
  readonly logger?: Logger
}
