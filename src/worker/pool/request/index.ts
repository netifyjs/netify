/**
 * What the pool sends a worker
 */
export type WorkerRequest<I> = {
  /**
   * Matches the reply to the job
   */
  readonly id: number

  /**
   * The job's input
   */
  readonly input: I
}
