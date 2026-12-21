import type { BunWorkerMessageEvent } from '../message/index.ts'
import type { NativeBunWorker } from '../worker/index.ts'

/**
 * Constructor for a native Bun Web Worker
 */
export type NativeBunWorkerConstructor = new (
  script: string | URL,
  options?: Readonly<Record<string, unknown>>,
) => NativeBunWorker

/**
 * Worker globals inside a Bun thread
 */
export type BunWorkerGlobal = {
  /**
   * Posts a message to the parent thread
   */
  readonly postMessage?: (message: unknown, transfer?: unknown[]) => void

  /**
   * Subscribes to messages from the parent thread
   */
  readonly addEventListener?: (
    type: 'message',
    listener: (event: BunWorkerMessageEvent) => void,
  ) => void

  /**
   * Bun Worker constructor on globalThis
   */
  readonly Worker?: NativeBunWorkerConstructor
}
