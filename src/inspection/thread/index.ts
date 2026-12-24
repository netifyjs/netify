/**
 * One thread that holds connections, at one moment
 */
export type ProbedThread = {
  /**
   * Its place among the server's threads, from 0
   */
  readonly number: number

  /**
   * False between a crash and its replacement
   */
  readonly isRunning: boolean

  /**
   * Connections it holds, or null over UDP
   */
  readonly connections: number | null

  /**
   * Share of a core it used since the last look, or null
   */
  readonly load: number | null

  /**
   * Bytes on their way to it
   */
  readonly waiting: number

  /**
   * Times it was replaced
   */
  readonly restarts: number
}
