/**
 * The work a service does for each job
 */
export type WorkerTask<I, O> = (input: I) => O | Promise<O>
