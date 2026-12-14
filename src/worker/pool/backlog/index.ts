import type { QueuedJob } from '../queued/index.ts'

/**
 * FIFO backlog of jobs waiting for a free worker thread
 * @class
 */
export class JobBacklog<I, O> {
  /**
   * Waiting slots used up before the backlog is trimmed
   */
  private static readonly trimAfter: number = 1024

  /**
   * Jobs waiting for a thread, oldest first from head
   */
  private items: QueuedJob<I, O>[]

  /**
   * Where the oldest waiting job sits
   */
  private head: number

  /**
   * Creates an empty backlog
   */
  public constructor() {
    this.items = []
    this.head = 0
  }

  /**
   * Number of jobs currently waiting
   */
  public get length(): number {
    return this.items.length - this.head
  }

  /**
   * Appends a waiting job to the back of the queue
   * @param queued job waiting for a thread
   */
  public push(queued: QueuedJob<I, O>): void {
    this.items.push(queued)
  }

  /**
   * Removes and returns the oldest waiting job, or undefined
   */
  public shift(): QueuedJob<I, O> | undefined {
    const queued = this.items[this.head]
    if (queued === undefined) return undefined

    this.head += 1
    return queued
  }

  /**
   * Drops backlog slots already handed out
   */
  public trim(): void {
    if (this.head === this.items.length) {
      this.items = []
      this.head = 0
      return
    }

    if (this.head < JobBacklog.trimAfter) return
    if (this.head * 2 < this.items.length) return

    this.items = this.items.slice(this.head)
    this.head = 0
  }

  /**
   * Rejects every waiting job with the given error text and clears the queue
   * @param message reason for rejecting waiting jobs
   */
  public rejectAll(message: string): void {
    for (let index = this.head; index < this.items.length; index++) {
      this.items[index]?.result.reject(new Error(message))
    }

    this.items = []
    this.head = 0
  }
}
