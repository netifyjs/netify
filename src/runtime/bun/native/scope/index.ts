import type { NativeBunWorkerConstructor } from '../factory/index.ts'
import type { BunWorkerMessageEvent } from '../message/index.ts'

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
