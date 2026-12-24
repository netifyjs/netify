import {
  Worker as NodeWorker,
  type Transferable as NodeTransferable,
} from 'node:worker_threads'

import type {
  RuntimeThread,
  RuntimeThreadOptions,
} from '../../../types/index.ts'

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
    const script = options.script.startsWith('data:')
      ? new URL(options.script)
      : options.script
    this.worker = new NodeWorker(script, {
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
   * Lets the process exit while the thread runs
   */
  public unref(): void {
    this.worker.unref()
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
