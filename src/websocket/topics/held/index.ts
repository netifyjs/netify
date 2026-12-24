import type { Flushable } from '../../../channel/flush/flushable/index.ts'
import { FlushScheduler } from '../../../channel/flush/scheduler/index.ts'

/**
 * Publishes waiting out the flush delay, with the joins and leaves between them
 * @class
 */
export class HeldTopics {
  /**
   * Milliseconds the first one waits
   */
  private readonly delay: number

  /**
   * Bytes it holds before it's full
   */
  private readonly limit: number

  /**
   * What to do on the native side, oldest first
   */
  private readonly steps: (() => void)[]

  /**
   * Bytes held right now
   */
  private bytes: number

  /**
   * Whether the steps are running
   */
  private running: boolean

  /**
   * @param delay milliseconds the first one waits
   * @param limit bytes it holds before it's full
   */
  public constructor(delay: number, limit: number) {
    this.delay = delay
    this.limit = limit
    this.steps = []
    this.bytes = 0
    this.running = false
  }

  /**
   * Whether nothing waits
   */
  public get isEmpty(): boolean {
    return this.steps.length === 0
  }

  /**
   * Whether the steps are running
   */
  public get isRunning(): boolean {
    return this.running
  }

  /**
   * Whether there's room for a message
   * @param bytes how big it is
   */
  public fits(bytes: number): boolean {
    return this.bytes + bytes < this.limit
  }

  /**
   * Asks for a send after the delay
   * @param target who runs the steps
   */
  public book(target: Flushable): void {
    FlushScheduler.shared.later(target, this.delay)
  }

  /**
   * Adds a step behind the others
   * @param step what to do
   * @param bytes size of its message
   */
  public add(step: () => void, bytes: number): void {
    this.steps.push(step)
    this.bytes += bytes
  }

  /**
   * Runs every step, late arrivals included
   */
  public run(): void {
    if (this.running) return

    this.running = true
    try {
      for (const step of this.steps) step()
    } finally {
      this.steps.length = 0
      this.bytes = 0
      this.running = false
    }
  }
}
