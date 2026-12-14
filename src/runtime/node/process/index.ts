import { type ChildProcess, spawn } from 'node:child_process'
import {
  Worker as NodeWorker,
  type Transferable as NodeTransferable,
  isMainThread,
  parentPort,
} from 'node:worker_threads'

import type {
  RuntimeProcess,
  RuntimeSpawnOptions,
  RuntimeThread,
  RuntimeThreadOptions,
  RuntimeWorkerChannel,
} from '../../types/index.ts'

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
    const child = spawn(
      process.execPath,
      [options.script, ...(options.argv ?? [])],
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

/**
 * RuntimeThread adapter backed by node:worker_threads
 * @class
 */
export class NodeThreadAdapter implements RuntimeThread {
  /**
   * Underlying Node worker thread
   */
  private readonly worker: NodeWorker

  /**
   * Registered error callbacks
   */
  private readonly errorListeners: ((error: unknown) => void)[]

  /**
   * Errors emitted before any error listener attached
   */
  private pendingErrors: unknown[]

  /**
   * @param options script, arguments and environment
   */
  public constructor(options: RuntimeThreadOptions) {
    this.errorListeners = []
    this.pendingErrors = []
    this.worker = new NodeWorker(options.script, {
      ...(options.argv === undefined ? {} : { argv: [...options.argv] }),
      ...(options.env === undefined ? {} : { env: options.env }),
    })
    this.worker.on('error', (error: unknown): void => {
      if (this.errorListeners.length === 0) {
        this.pendingErrors.push(error)
        return
      }

      for (const listener of this.errorListeners) {
        listener(error)
      }
    })
  }

  /**
   * Posts a message to the worker thread
   * @param message payload to deliver
   * @param transfer optional transferable objects
   */
  public postMessage(message: unknown, transfer?: readonly unknown[]): void {
    if (transfer === undefined) {
      this.worker.postMessage(message)
      return
    }

    this.worker.postMessage(message, [...transfer] as NodeTransferable[])
  }

  /**
   * Terminates the worker thread
   */
  public async terminate(): Promise<void> {
    await this.worker.terminate()
  }

  /**
   * Registers a message listener
   * @param listener receives posted messages
   */
  public onMessage(listener: (message: unknown) => void): void {
    this.worker.on('message', (message: unknown): void => {
      listener(message)
    })
  }

  /**
   * Registers an error listener
   * @param listener receives uncaught errors
   */
  public onError(listener: (error: unknown) => void): void {
    this.errorListeners.push(listener)
    if (this.pendingErrors.length === 0) return

    const queued = this.pendingErrors
    this.pendingErrors = []
    for (const error of queued) {
      listener(error)
    }
  }

  /**
   * Registers a close listener
   * @param listener called once the worker exits
   */
  public onClose(listener: () => void): void {
    this.worker.on('exit', (): void => {
      listener()
    })
  }
}

/**
 * Worker channel backed by parentPort
 * @class
 */
export class NodeWorkerChannel implements RuntimeWorkerChannel {
  /**
   * Parent channel inside a worker, or null
   */
  public static current(): RuntimeWorkerChannel | null {
    if (isMainThread || parentPort === null) return null

    return new NodeWorkerChannel()
  }

  /**
   * Creates a parentPort wrapper
   */
  private constructor() {
    return
  }

  /**
   * Posts a message to the parent thread
   * @param message payload to deliver
   * @param transfer optional transferable objects
   */
  public postMessage(message: unknown, transfer?: readonly unknown[]): void {
    if (parentPort === null) return
    if (transfer === undefined) {
      parentPort.postMessage(message)
      return
    }

    parentPort.postMessage(message, [...transfer] as NodeTransferable[])
  }

  /**
   * Listens for messages from the parent thread
   * @param listener receives posted messages
   */
  public onMessage(listener: (message: unknown) => void): void {
    if (parentPort === null) return

    parentPort.on('message', (message: unknown): void => {
      listener(message)
    })
  }
}
