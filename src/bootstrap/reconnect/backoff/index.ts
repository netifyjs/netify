import type { ReconnectOptions } from '../options/index.ts'

/**
 * Exponential backoff schedule with jitter
 * @class
 */
export class Backoff {
  /**
   * Infinity to keep trying forever
   */
  public readonly maxAttempts: number

  /**
   * First retry wait, in ms
   */
  private readonly initialDelay: number

  /**
   * Longest wait, in ms
   */
  private readonly maxDelay: number

  /**
   * Growth per attempt
   */
  private readonly factor: number

  /**
   * Random spread, 0 to 1
   */
  private readonly jitter: number

  /**
   * Checks options and fills defaults
   * @param options backoff timing
   */
  public constructor(options: ReconnectOptions = {}) {
    const reason = Backoff.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    this.initialDelay = options.initialDelay ?? 100
    this.maxDelay = options.maxDelay ?? 30_000
    this.factor = options.factor ?? 2
    this.jitter = options.jitter ?? 0.2
    this.maxAttempts = options.maxAttempts ?? Number.POSITIVE_INFINITY
  }

  /**
   * Error text for the first bad setting, or null
   * @param options what the caller passed in
   */
  private static refusal(options: ReconnectOptions): string | null {
    if ((options.initialDelay ?? 1) <= 0) return 'Delay is invalid'
    if ((options.maxDelay ?? 1) <= 0) return 'Delay is invalid'
    if ((options.factor ?? 1) < 1) return 'Factor is invalid'
    if ((options.jitter ?? 0) < 0 || (options.jitter ?? 0) > 1) {
      return 'Jitter is invalid'
    }

    if ((options.maxAttempts ?? 1) < 1) return 'Attempts are invalid'

    return null
  }

  /**
   * Exponential delay capped at maxDelay, then jittered either way
   * @param attempt counts from 1
   */
  public delayFor(attempt: number): number {
    const base = Math.min(
      this.maxDelay,
      this.initialDelay * this.factor ** (attempt - 1),
    )

    const spread = base * this.jitter
    return Math.max(0, Math.round(base - spread + Math.random() * spread * 2))
  }
}
