import type { WorkerReply, WorkerRequest } from '../pool/index.ts'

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
    addEventListener(
      'message',
      (event: MessageEvent<WorkerRequest<I>>): void => {
        void this.answer(event.data)
      },
    )
  }

  /**
   * Runs one job and posts the result or the error back
   * @param request the job
   */
  private async answer(request: WorkerRequest<I>): Promise<void> {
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
      postMessage(reply)
    } catch {
      const refusal: WorkerReply<O> = {
        id: request.id,
        error: 'Output is invalid',
      }
      postMessage(refusal)
    }
  }
}
