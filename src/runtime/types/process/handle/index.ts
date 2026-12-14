/**
 * Spawned child process handle with IPC support
 */
export type RuntimeProcess = {
  /**
   * Operating system process identifier
   */
  readonly pid: number

  /**
   * Exit status, or null
   */
  readonly exitCode: number | null

  /**
   * Whether the process was killed
   */
  readonly killed: boolean

  /**
   * Resolves with the exit code
   */
  readonly exited: Promise<number>

  /**
   * Sends a structured IPC message to the child
   * @param message payload to send
   */
  send(message: unknown): void

  /**
   * Signals the child process to stop
   * @param signal signal name or number
   */
  kill(signal?: NodeJS.Signals | number): void
}
