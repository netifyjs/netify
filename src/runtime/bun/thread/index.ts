import { RuntimePreload } from '../../preload/index.ts'
import type { RuntimeThreadOptions } from '../../types/process/options/index.ts'
import type { RuntimeThread } from '../../types/process/thread/index.ts'
import type { BunWorkerErrorEvent } from '../native/error/index.ts'
import type { BunWorkerMessageEvent } from '../native/message/index.ts'
import type { BunWorkerGlobal } from '../native/scope/index.ts'
import type { NativeBunWorker } from '../native/worker/index.ts'

/**
 * Wrapper around a Bun Web Worker thread
 * @class
 */
export class BunThreadAdapter implements RuntimeThread {
  /**
   * Native Bun Worker instance
   */
  private readonly raw: NativeBunWorker

  /**
   * @param raw native Bun Worker
   */
  public constructor(raw: NativeBunWorker) {
    this.raw = raw
  }

  /**
   * Spawns a Bun Worker thread
   * @param options script, arguments and environment
   */
  public static spawn(options: RuntimeThreadOptions): RuntimeThread {
    const workerGlobal = globalThis as unknown as BunWorkerGlobal
    const WorkerConstructor = workerGlobal.Worker
    if (typeof WorkerConstructor !== 'function') {
      throw new Error('Worker threads are not available')
    }

    const preload = options.isBare === true ? null : RuntimePreload.shared.path
    const workerOptions: Record<string, unknown> = {}
    if (preload !== null) workerOptions['preload'] = [preload]
    if (options.env !== undefined) workerOptions['env'] = options.env
    if (options.argv !== undefined) workerOptions['argv'] = [...options.argv]

    const raw = new WorkerConstructor(options.script, workerOptions)
    return new BunThreadAdapter(raw)
  }

  /**
   * Posts a message to the worker thread
   * @param message payload to deliver
   * @param transfer optional transferable objects
   */
  public postMessage(message: unknown, transfer?: readonly unknown[]): void {
    if (transfer === undefined) {
      this.raw.postMessage(message)
      return
    }

    this.raw.postMessage(message, {
      /**
       * Ownership transfers
       */
      transfer: [...transfer],
    })
  }

  /**
   * Terminates the worker thread
   */
  public terminate(): void {
    this.raw.terminate()
  }

  /**
   * Lets the process exit while the thread runs
   */
  public unref(): void {
    this.raw.unref()
  }

  /**
   * Registers a message listener
   * @param listener receives posted messages
   */
  public onMessage(listener: (message: unknown) => void): void {
    this.raw.addEventListener(
      'message',
      (event: BunWorkerMessageEvent): void => {
        listener(event.data)
      },
    )
  }

  /**
   * Registers an error listener
   * @param listener receives uncaught errors
   */
  public onError(listener: (error: unknown) => void): void {
    this.raw.addEventListener('error', (event: BunWorkerErrorEvent): void => {
      const error: unknown = event.error ?? new Error(event.message)
      listener(error)
    })
  }

  /**
   * Registers a close listener
   * @param listener close callback
   */
  public onClose(listener: () => void): void {
    this.raw.addEventListener('close', (): void => {
      listener()
    })
  }
}
