/**
 * What a worker sends back
 */
export type WorkerReply<O> = {
  /**
   * Same id as the request
   */
  readonly id: number

  /**
   * The result
   */
  readonly output?: O

  /**
   * Error message
   */
  readonly error?: string
}
