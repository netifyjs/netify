/**
 * What to run and how many copies
 */
export type ClusterOptions = {
  /**
   * Path to the entry file
   */
  readonly script: string

  /**
   * Defaults to one per CPU core
   */
  readonly workers?: number

  /**
   * On by default, set false to leave crashed workers stopped
   */
  readonly restart?: boolean

  /**
   * Appended after the script path
   */
  readonly argv?: readonly string[]

  /**
   * Merged over the parent's environment
   */
  readonly env?: Readonly<Record<string, string>>

  /**
   * Milliseconds a stopping worker gets before kill, 10000 by default
   */
  readonly stopTimeout?: number

  /**
   * Milliseconds reload waits for a new worker to call ready, 10000 by default
   */
  readonly readyTimeout?: number
}
