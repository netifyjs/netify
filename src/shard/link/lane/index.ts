import type { RuntimeTimeout } from '../../../runtime/types/index.ts'
import type { Expiring } from '../expiring/index.ts'

/**
 * Entries that all live equally long, watched by one timer
 * @class
 */
export class ExpiryLane<K, V extends Expiring> {
  /**
   * Milliseconds an entry lives
   */
  private readonly timeout: number

  /**
   * Takes each entry that ran out
   */
  private readonly onExpire: (key: K, entry: V) => void

  /**
   * Runs once the timer finds nothing left, or null
   */
  private readonly onEmpty: (() => void) | null

  /**
   * Live entries, oldest first
   */
  private readonly entries: Map<K, V>

  /**
   * Fires around the oldest expiry, or null
   */
  private timer: RuntimeTimeout | null

  /**
   * @param timeout milliseconds an entry lives
   * @param onExpire takes each entry that ran out
   * @param onEmpty runs once the timer finds nothing left, or null
   */
  public constructor(
    timeout: number,
    onExpire: (key: K, entry: V) => void,
    onEmpty: (() => void) | null = null,
  ) {
    this.timeout = timeout
    this.onExpire = onExpire
    this.onEmpty = onEmpty
    this.entries = new Map<K, V>()
    this.timer = null
  }

  /**
   * Live entries
   */
  public get size(): number {
    return this.entries.size
  }

  /**
   * Clock time an entry added now runs out
   */
  public expiry(): number {
    return performance.now() + this.timeout
  }

  /**
   * Adds an entry
   * @param key names it
   * @param entry what to keep
   */
  public add(key: K, entry: V): void {
    this.entries.set(key, entry)
    if (this.timer === null) this.arm(this.timeout)
  }

  /**
   * Looks up a live entry
   * @param key names it
   */
  public get(key: K): V | undefined {
    return this.entries.get(key)
  }

  /**
   * Removes an entry
   * @param key names it
   */
  public delete(key: K): boolean {
    return this.entries.delete(key)
  }

  /**
   * Every key and entry, oldest first
   */
  public all(): [K, V][] {
    return [...this.entries]
  }

  /**
   * Stops the timer and forgets every entry
   */
  public close(): void {
    if (this.timer !== null) clearTimeout(this.timer)
    this.timer = null
    this.entries.clear()
  }

  /**
   * Sets the timer
   * @param delay milliseconds from now
   */
  private arm(delay: number): void {
    this.timer = setTimeout(
      (): void => {
        this.timer = null
        this.sweep()
      },
      Math.max(1, delay),
    )
    this.timer.unref()
  }

  /**
   * Expires every entry past its time and waits for the next one
   */
  private sweep(): void {
    const now = performance.now()
    for (const [key, entry] of this.entries) {
      if (entry.at > now) {
        if (this.timer === null) this.arm(entry.at - now)
        return
      }

      this.entries.delete(key)
      this.onExpire(key, entry)
    }

    if (this.entries.size === 0) this.onEmpty?.()
  }
}
