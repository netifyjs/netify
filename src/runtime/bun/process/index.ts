import type { RuntimeProcess } from '../../types/process/handle/index.ts'
import { RuntimePreload } from '../../preload/index.ts'
import type { RuntimeSpawnOptions } from '../../types/process/spawn/index.ts'
import type { BunGlobal } from '../native/global/index.ts'
import type { NativeBunSubprocess } from '../native/subprocess/index.ts'

/**
 * Wrapper around a Bun spawned child process
 * @class
 */
export class BunProcessAdapter implements RuntimeProcess {
  /**
   * Native Bun subprocess handle
   */
  private readonly raw: NativeBunSubprocess

  /**
   * @param raw native subprocess
   */
  public constructor(raw: NativeBunSubprocess) {
    this.raw = raw
  }

  /**
   * Spawns a child process with IPC via Bun.spawn
   * @param bun native Bun namespace
   * @param options script, arguments, environment and callbacks
   */
  public static spawn(
    bun: BunGlobal,
    options: RuntimeSpawnOptions,
  ): RuntimeProcess {
    const preload = RuntimePreload.shared.path
    const raw = bun.spawn({
      /**
       * Executable and script command line
       */
      cmd: [
        process.execPath,
        ...(preload === null ? [] : ['--preload', preload]),
        options.script,
        ...(options.argv ?? []),
      ],
      ...(options.env === undefined ? {} : { env: options.env }),
      /**
       * No child stdin
       */
      stdin: 'ignore',
      /**
       * Forward child output
       */
      stdout: 'inherit',
      /**
       * Forward child errors
       */
      stderr: 'inherit',
      ...(options.onMessage === undefined
        ? {}
        : {
            /**
             * Receives IPC messages from the child
             */
            ipc: (message: unknown): void => {
              options.onMessage?.(message)
            },
          }),
      ...(options.onExit === undefined
        ? {}
        : {
            /**
             * Child exit callback
             */
            onExit: (
              _subprocess: NativeBunSubprocess,
              exitCode: number | null,
            ): void => {
              options.onExit?.(exitCode)
            },
          }),
    })
    return new BunProcessAdapter(raw)
  }

  /**
   * Process identifier
   */
  public get pid(): number {
    return this.raw.pid
  }

  /**
   * Exit status, or null
   */
  public get exitCode(): number | null {
    return this.raw.exitCode
  }

  /**
   * Whether the process was killed
   */
  public get killed(): boolean {
    return this.raw.killed
  }

  /**
   * Resolves with the exit code
   */
  public get exited(): Promise<number> {
    return this.raw.exited
  }

  /**
   * Sends an IPC message to the child
   * @param message payload to send
   */
  public send(message: unknown): void {
    this.raw.send(message)
  }

  /**
   * Sends a signal to the child
   * @param signal signal name or number
   */
  public kill(signal?: NodeJS.Signals | number): void {
    this.raw.kill(signal)
  }
}
