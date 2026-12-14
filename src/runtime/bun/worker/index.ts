import type { RuntimeWorkerChannel } from '../../types/process/worker/index.ts'
import type { BunGlobal } from '../native/global/index.ts'
import type { BunWorkerMessageEvent } from '../native/message/index.ts'
import type { BunWorkerGlobal } from '../native/scope/index.ts'

/**
 * Worker channel backed by Bun thread globals
 * @class
 */
export class BunWorkerChannel implements RuntimeWorkerChannel {
  /**
   * Global message sender
   */
  private readonly send: (message: unknown, transfer?: unknown[]) => void

  /**
   * Global event subscriber
   */
  private readonly listen: (
    type: 'message',
    listener: (event: BunWorkerMessageEvent) => void,
  ) => void

  /**
   * @param send global postMessage function
   * @param listen global addEventListener function
   */
  private constructor(
    send: (message: unknown, transfer?: unknown[]) => void,
    listen: (
      type: 'message',
      listener: (event: BunWorkerMessageEvent) => void,
    ) => void,
  ) {
    this.send = send
    this.listen = listen
  }

  /**
   * Parent channel inside a Bun worker, or null
   * @param bun native Bun namespace
   */
  public static current(bun: BunGlobal): RuntimeWorkerChannel | null {
    if (bun.isMainThread) return null

    const workerGlobal = globalThis as unknown as BunWorkerGlobal
    const send = workerGlobal.postMessage
    const listen = workerGlobal.addEventListener
    if (typeof send !== 'function' || typeof listen !== 'function') return null

    return new BunWorkerChannel(send, listen)
  }

  /**
   * Posts a message to the parent thread
   * @param message payload to deliver
   * @param transfer optional transferable objects
   */
  public postMessage(message: unknown, transfer?: readonly unknown[]): void {
    const send = this.send
    if (transfer === undefined) {
      send(message)
      return
    }

    send(message, [...transfer])
  }

  /**
   * Listens for messages from the parent thread
   * @param listener receives posted messages
   */
  public onMessage(listener: (message: unknown) => void): void {
    const listen = this.listen
    listen('message', (event: BunWorkerMessageEvent): void => {
      listener(event.data)
    })
  }
}
