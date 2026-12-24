/**
 * Options for spawning a worker thread
 */
export type RuntimeThreadOptions = {
  /**
   * Script entry path to run in the thread
   */
  readonly script: string

  /**
   * Extra arguments exposed to the thread
   */
  readonly argv?: readonly string[] | undefined

  /**
   * Environment variables passed into the thread
   */
  readonly env?: Readonly<Record<string, string>> | undefined

  /**
   * Skips the module other threads load first
   */
  readonly isBare?: boolean | undefined
}
