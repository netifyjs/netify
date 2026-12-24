import { type ChildProcess, spawn } from 'node:child_process'
import { pathToFileURL } from 'node:url'

import { RuntimePreload } from '../../../preload/index.ts'
import type {
  RuntimeProcess,
  RuntimeSpawnOptions,
} from '../../../types/index.ts'

/**
 * RuntimeProcess adapter backed by node:child_process
 * @class
 */
export class NodeProcessAdapter implements RuntimeProcess {
  /**
   * Resolves with the child exit code
   */
  public readonly exited: Promise<number>

  /**
   * Underlying Node child process
   */
  private readonly child: ChildProcess

  /**
   * @param options script, args, env and callbacks
   */
  public constructor(options: RuntimeSpawnOptions) {
    const preload = RuntimePreload.shared.path
    const child = spawn(
      process.execPath,
      [
        ...(preload === null ? [] : ['--import', pathToFileURL(preload).href]),
        options.script,
        ...(options.argv ?? []),
      ],
      {
        /**
         * Inherit output and open IPC
         */
        stdio: ['ignore', 'inherit', 'inherit', 'ipc'],
        ...(options.env === undefined ? {} : { env: options.env }),
      },
    )
    this.child = child

    if (options.onMessage !== undefined) {
      const listener = options.onMessage
      child.on('message', (message: unknown): void => {
        listener(message)
      })
    }

    this.exited = new Promise<number>(
      (resolve: (code: number) => void): void => {
        let settled = false

        child.once('exit', (code: number | null): void => {
          if (settled) return

          settled = true
          options.onExit?.(code)
          resolve(code ?? 1)
        })

        child.on('error', (): void => {
          if (settled) return

          settled = true
          options.onExit?.(null)
          resolve(1)
        })
      },
    )
  }

  /**
   * Process identifier, or 0 if spawn failed
   */
  public get pid(): number {
    return this.child.pid ?? 0
  }

  /**
   * Exit status once stopped, or null
   */
  public get exitCode(): number | null {
    return this.child.exitCode
  }

  /**
   * Whether the process was killed
   */
  public get killed(): boolean {
    return this.child.killed
  }

  /**
   * Sends an IPC message to the child process
   * @param message payload to deliver
   */
  public send(message: unknown): void {
    if (!this.child.connected) return

    this.child.send(message as Parameters<ChildProcess['send']>[0])
  }

  /**
   * Signals the child process
   * @param signal signal name or number
   */
  public kill(signal?: NodeJS.Signals | number): void {
    this.child.kill(signal)
  }
}
