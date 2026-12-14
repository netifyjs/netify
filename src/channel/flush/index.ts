import type { RuntimeTimeout } from '../../runtime/types/index.ts'

/**
 * Something with written bytes that a later flush sends
 */
export type Flushable = {
  /**
   * Sends everything that was asked to go out
   */
  send(): void
}

/**
 * Targets waiting out one delay and their timer
 */
type Delayed = {
  /**
   * Flushes waiting for this delay
   */
  readonly targets: Set<Flushable>

  /**
   * Timer firing at the end of the delay
   */
  readonly timer: RuntimeTimeout
}

/**
 * Sends flushes asked for outside a channel's own read in one go
 * @class
 */
export class FlushScheduler {
  /**
   * The one every channel in this thread uses
   */
  public static readonly shared: FlushScheduler = new FlushScheduler()

  /**
   * Channel reads running right now
   */
  private reads: number

  /**
   * Flushes waiting for the end of this turn, each target asks once
   */
  private due: Flushable[]

  /**
   * Spare array swapped in during a sweep
   */
  private spare: Flushable[]

  /**
   * Whether a sweep is already on its way
   */
  private booked: boolean

  /**
   * Flushes waiting out a delay, by length of delay
   */
  private readonly delayed: Map<number, Delayed>

  /**
   * Sends every flush that's due
   */
  private readonly sweep: () => void

  /**
   * Sends every flush that waited out a delay
   */
  private readonly expire: (delay: number) => void

  /**
   * Starts with nothing waiting
   */
  public constructor() {
    this.reads = 0
    this.due = []
    this.spare = []
    this.booked = false
    this.delayed = new Map<number, Delayed>()
    this.sweep = (): void => {
      const due = this.due
      this.due = this.spare
      this.spare = due
      this.booked = false

      try {
        for (const target of due) target.send()
      } finally {
        due.length = 0
      }
    }
    this.expire = (delay: number): void => {
      const entry = this.delayed.get(delay)
      if (entry === undefined) return

      this.delayed.delete(delay)
      for (const target of entry.targets) target.send()
    }
  }

  /**
   * Notes that a channel started handling a read
   */
  public enter(): void {
    this.reads += 1
  }

  /**
   * Notes that a channel finished handling a read
   */
  public leave(): void {
    this.reads -= 1
  }

  /**
   * Sends a flush at the end of the turn, or once this tick's code is done
   * @param target what to send, asked for once per send
   */
  public schedule(target: Flushable): void {
    this.due.push(target)
    if (this.booked) return

    this.booked = true
    if (this.reads > 0) setImmediate(this.sweep)
    else queueMicrotask(this.sweep)
  }

  /**
   * Sends a flush after a delay, together with others waiting as long
   * @param target what to send
   * @param delay milliseconds to wait
   */
  public later(target: Flushable, delay: number): void {
    const entry = this.delayed.get(delay)
    if (entry !== undefined) {
      entry.targets.add(target)
      return
    }

    const timer = setTimeout(this.expire, delay, delay)
    timer.unref()
    this.delayed.set(delay, {
      targets: new Set<Flushable>([target]),
      timer,
    })
  }

  /**
   * Drops a delayed flush that no longer needs sending
   * @param target what was waiting
   */
  public cancel(target: Flushable): void {
    if (this.delayed.size === 0) return

    for (const [delay, entry] of this.delayed) {
      if (!entry.targets.delete(target)) continue
      if (entry.targets.size > 0) continue

      clearTimeout(entry.timer)
      this.delayed.delete(delay)
    }
  }
}
