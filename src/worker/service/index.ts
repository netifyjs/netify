import { Runtime } from '../../runtime/index.ts'
import type { RuntimeWorkerChannel } from '../../runtime/types/index.ts'
import type { WorkerReply } from '../pool/reply/index.ts'
import type { WorkerRequest } from '../pool/request/index.ts'

/**
 * The work a service does for each job
 */
export type WorkerTask<I, O> = (input: I) => O | Promise<O>

/**
 * Runs inside a worker thread and answers a WorkerPool's jobs
 * @class
 */
export class WorkerService<I, O> {
  /**
   * What to do with each job
   */
  private readonly task: WorkerTask<I, O>

  /**
   * Wraps the work this thread does
   * @param task turns a job's input into its output
   */
  public constructor(task: WorkerTask<I, O>) {
    this.task = task
  }

  /**
   * Starts answering jobs sent to this thread
   */
  public listen(): void {
    const channel = Runtime.current.workerChannel()
    if (channel === null) return

    channel.onMessage((data: unknown): void => {
      void this.answer(channel, data as WorkerRequest<I>)
    })
  }

  /**
   * Runs one job and posts the result or the error back
   * @param channel parent message channel
   * @param request the job
   */
  private async answer(
    channel: RuntimeWorkerChannel,
    request: WorkerRequest<I>,
  ): Promise<void> {
    let reply: WorkerReply<O>
    try {
      reply = { id: request.id, output: await this.task(request.input) }
    } catch (error) {
      reply = {
        id: request.id,
        error: error instanceof Error ? error.message : 'Task failed',
      }
    }

    try {
      channel.postMessage(reply)
    } catch {
      const refusal: WorkerReply<O> = {
        id: request.id,
        error: 'Output is invalid',
      }
      channel.postMessage(refusal)
    }
  }
}
