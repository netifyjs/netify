import { ConsoleLogger } from '../../../logger/index.ts'
import { Runtime } from '../../../runtime/index.ts'

/**
 * Message carrying shared memory into a worker thread
 */
export type SharedMessage = {
  /**
   * Tags the message
   */
  readonly kind: 'netify:shared'

  /**
   * Shared memory buffer
   */
  readonly buffer: SharedArrayBuffer
}

/**
 * Control messages exchanged between WorkerGroup and its threads
 * @class
 */
export class WorkerProtocol {
  /**
   * Shared singleton instance
   */
  public static readonly shared: WorkerProtocol = new WorkerProtocol()

  /**
   * Tells a thread to stop
   */
  public static readonly stopMessage: string = 'netify:stop'

  /**
   * Sent by a thread with a stop callback
   */
  public static readonly stoppableMessage: string = 'netify:stoppable'

  /**
   * Prevents external instantiation
   */
  private constructor() {
    return
  }

  /**
   * Builds a shared memory handoff message
   * @param buffer shared memory to pass
   */
  public createShared(buffer: SharedArrayBuffer): SharedMessage {
    return {
      kind: 'netify:shared',
      buffer,
    }
  }

  /**
   * Waits for the shared memory from inside a worker thread
   */
  public awaitShared(): Promise<SharedArrayBuffer> {
    const channel = Runtime.current.workerChannel()
    if (channel === null) {
      return Promise.reject(new Error('Not running in a worker thread'))
    }

    const { promise, resolve } = Promise.withResolvers<SharedArrayBuffer>()
    let settled = false

    channel.onMessage((data: unknown): void => {
      if (settled || !this.isShared(data)) return
      settled = true
      resolve(data.buffer)
    })
    return promise
  }

  /**
   * Runs a callback before this worker thread stops
   * @param callback cleanup to run
   */
  public onStop(callback: () => void | Promise<void>): void {
    const channel = Runtime.current.workerChannel()
    if (channel === null) return

    let stopped = false
    channel.onMessage((data: unknown): void => {
      if (stopped || data !== WorkerProtocol.stopMessage) return
      stopped = true
      void Promise.resolve()
        .then(callback)
        .then(
          (): void => {
            process.exit(0)
          },
          (err: unknown): void => {
            new ConsoleLogger().warn({ err }, 'Stop callback failed')
            process.exit(1)
          },
        )
    })
    channel.postMessage(WorkerProtocol.stoppableMessage)
  }

  /**
   * Spots the shared memory message
   * @param data whatever the thread was sent
   */
  private isShared(data: unknown): data is SharedMessage {
    return (
      typeof data === 'object' &&
      data !== null &&
      'kind' in data &&
      data.kind === 'netify:shared'
    )
  }
}
