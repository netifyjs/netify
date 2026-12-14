/**
 * Structural shape of a Bun spawned child process
 */
export type NativeBunSubprocess = {
  /**
   * Process identifier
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
   * Sends an IPC message
   * @param message payload to send
   */
  send(message: unknown): void

  /**
   * Sends a signal to the child
   * @param signal signal name or number
   */
  kill(signal?: NodeJS.Signals | number): void
}
