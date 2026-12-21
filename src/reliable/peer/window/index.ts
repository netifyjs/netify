import type { PeerOptions } from '../options/index.ts'
import type { PeerRtt } from '../rtt/index.ts'

/**
 * Loss-based congestion window and byte send rate limiter for one peer
 * @class
 */
export class CongestionWindow {
  /**
   * Reliable messages allowed in flight right now
   */
  public limit: number

  /**
   * Bytes left under the rate limit
   */
  public tokens: number

  /**
   * Whether an explicit byte send rate limit is active
   */
  public readonly rateLimited: boolean

  /**
   * Maximum packet size in bytes
   */
  private readonly mtu: number

  /**
   * Maximum reliable window per lane
   */
  private readonly maxWindow: number

  /**
   * Whether loss-based congestion window control is enabled
   */
  private readonly enabled: boolean

  /**
   * Whether pacing already holds sends to the path
   */
  private readonly paced: boolean

  /**
   * Window past which growth slows down
   */
  private threshold: number

  /**
   * Most bytes per second sent, 0 for no limit
   */
  private readonly maxSendRate: number

  /**
   * Peer round trip tracker
   */
  private readonly rtt: PeerRtt

  /**
   * Last time the congestion window shrank
   */
  private lastCutAt: number

  /**
   * Timestamp of the last token refill
   */
  private refilledAt: number

  /**
   * Fresh congestion window and send rate state
   * @param options peer limits and rate settings
   * @param rtt round trip estimator
   * @param now current time in ms
   */
  public constructor(options: PeerOptions, rtt: PeerRtt, now: number) {
    this.mtu = options.mtu
    this.maxWindow = options.window
    this.enabled = options.congestion
    this.paced = options.pacing
    this.threshold = Number.POSITIVE_INFINITY
    this.maxSendRate = options.maxSendRate
    this.rateLimited = options.maxSendRate !== 0
    this.rtt = rtt
    this.limit = options.congestion
      ? Math.min(options.window, 64)
      : options.window
    this.lastCutAt = Number.NEGATIVE_INFINITY
    this.tokens = options.maxSendRate
    this.refilledAt = now
  }

  /**
   * Tops up the send budget
   * @param now current time in ms
   */
  public refill(now: number): void {
    const rate = this.maxSendRate
    if (rate === 0) return

    const burst = Math.max(this.mtu * 4, rate / 20)
    this.tokens = Math.min(
      burst,
      this.tokens + (rate * (now - this.refilledAt)) / 1000,
    )
    this.refilledAt = now
  }

  /**
   * Halves the congestion window
   * @param now current time in ms
   */
  public cut(now: number): void {
    if (!this.enabled) return
    if (now - this.lastCutAt < Math.max(this.rtt.smoothed, 1)) return

    this.lastCutAt = now
    this.limit = Math.max(16, Math.floor(this.limit / 2))
    if (!this.paced) this.threshold = this.limit
  }

  /**
   * Grows the congestion window after acks
   * @param count acked message count
   */
  public grow(count: number): void {
    if (!this.enabled) return

    const step = this.limit < this.threshold ? count : count / this.limit
    this.limit = Math.min(this.maxWindow, this.limit + step)
  }
}
