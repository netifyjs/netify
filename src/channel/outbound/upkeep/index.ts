import type { RuntimeTimeout } from '../../../runtime/types/index.ts'

/**
 * Something that tidies itself on a slow shared timer
 */
export type Tidy = {
  /**
   * Tidies up and says whether it wants another visit
   */
  tidy(): boolean
}

/**
 * One unref'd timer that visits outbound buffers needing slow housekeeping
 * @class
 */
export class Upkeep {
  /**
   * The one every stream buffer shares
   */
  public static readonly shared: Upkeep = new Upkeep(100)

  /**
   * Milliseconds between visits
   */
  private readonly interval: number

  /**
   * Who gets the next visit
   */
  private readonly waiting: Set<Tidy>

  /**
   * The next visit, or null
   */
  private timer: RuntimeTimeout | null

  /**
   * Visits everyone once and books the next round
   */
  private readonly visit: () => void

  /**
   * @param interval milliseconds between visits
   */
  public constructor(interval: number) {
    this.interval = interval
    this.waiting = new Set<Tidy>()
    this.timer = null
    this.visit = (): void => {
      this.timer = null

      for (const target of this.waiting) {
        if (!target.tidy()) this.waiting.delete(target)
      }

      if (this.waiting.size > 0) this.arm()
    }
  }

  /**
   * Adds a buffer to the round
   * @param target what to visit
   */
  public watch(target: Tidy): void {
    this.waiting.add(target)
    if (this.timer === null) this.arm()
  }

  /**
   * Takes a buffer out of the round
   * @param target what was visited
   */
  public forget(target: Tidy): void {
    this.waiting.delete(target)
  }

  /**
   * Books the next visit without keeping the process up
   */
  private arm(): void {
    this.timer = setTimeout(this.visit, this.interval)
    this.timer.unref()
  }
}
