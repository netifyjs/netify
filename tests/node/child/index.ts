import { type ChildProcessByStdio, spawn } from 'node:child_process'
import { once } from 'node:events'
import { Readable } from 'node:stream'

/**
 * Child process with the methods of a Bun one
 * @class
 */
export class TestChild {
  /**
   * Process underneath
   */
  private readonly child: ChildProcessByStdio<null, Readable, Readable>

  /**
   * What it prints
   */
  public readonly stdout: ReadableStream

  /**
   * What it complains about
   */
  public readonly stderr: ReadableStream

  /**
   * Exit code once it's gone
   */
  public readonly exited: Promise<number | null>

  /**
   * @param command script to run, or code after -e
   */
  public constructor(command: readonly string[]) {
    const child = spawn(process.execPath, command, {
      stdio: ['ignore', 'pipe', 'pipe', 'ipc'],
    }) as ChildProcessByStdio<null, Readable, Readable>

    this.child = child
    this.stdout = Readable.toWeb(child.stdout)
    this.stderr = Readable.toWeb(child.stderr)
    this.exited = once(child, 'exit').then((): number | null => child.exitCode)
  }

  /**
   * Exit code, or null
   */
  public get exitCode(): number | null {
    return this.child.exitCode
  }

  /**
   * Sends it a signal
   * @param signal which one
   */
  public kill(signal: NodeJS.Signals): void {
    this.child.kill(signal)
  }

  /**
   * Closes the channel to it
   */
  public disconnect(): void {
    this.child.disconnect()
  }
}
