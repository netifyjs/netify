/**
 * Options for spawning a worker child process
 */
export type RuntimeSpawnOptions = {
  /**
   * Script entry path to execute
   */
  readonly script: string

  /**
   * Extra command-line arguments
   */
  readonly argv?: readonly string[] | undefined

  /**
   * Environment variables for the child process
   */
  readonly env?: Readonly<Record<string, string | undefined>> | undefined

  /**
   * Receives IPC messages sent by the child
   * @param message incoming IPC payload
   */
  readonly onMessage?: ((message: unknown) => void) | undefined

  /**
   * Fires after the child exits
   * @param exitCode exit status, or null
   */
  readonly onExit?: ((exitCode: number | null) => void) | undefined
}
