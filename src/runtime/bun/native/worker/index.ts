import type { BunWorkerErrorEvent } from '../error/index.ts'
import type { BunWorkerMessageEvent } from '../message/index.ts'

/**
 * Structural shape of a native Bun Web Worker
 */
export type NativeBunWorker = {
  /**
   * Posts a message to the worker thread
   * @param message payload to deliver
   * @param options optional transfer list
   */
  postMessage(
    message: unknown,
    options?: {
      /**
       * Ownership transfers
       */
      readonly transfer: unknown[]
    },
  ): void

  /**
   * Terminates the worker thread
   */
  terminate(): void

  /**
   * Lets the process exit while the worker runs
   */
  unref(): void

  /**
   * Registers a worker lifecycle listener
   * @param type event name
   * @param listener event callback
   */
  addEventListener(
    type: 'message',
    listener: (event: BunWorkerMessageEvent) => void,
  ): void
  addEventListener(
    type: 'error',
    listener: (event: BunWorkerErrorEvent) => void,
  ): void
  addEventListener(type: 'close', listener: () => void): void
}
