import {
  type Transferable as NodeTransferable,
  isMainThread,
  parentPort,
} from 'node:worker_threads'

import type { RuntimeWorkerChannel } from '../../../types/index.ts'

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
   * Sets up a parentPort wrapper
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
