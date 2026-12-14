/**
 * Round trip estimator, retransmission timeout and delay gauge for one peer
 * @class
 */
export class PeerRtt {
  /**
   * Longest resend wait in ms
   */
  public static readonly maxTimeout: number = 1000

  /**
   * Round trip samples a round needs before its mean counts
   */
  private static readonly rttSample: number = 16

  /**
   * Rise over the calm round trip that counts as delay
   */
  private static readonly delayRise: number = 1.5

  /**
   * How long the calm round trip is remembered, in ms
   */
  private static readonly calmSpan: number = 10_000

  /**
   * Smoothed round trip in ms
   */
  public smoothed: number

  /**
   * Round trip variation in ms
   */
  public variation: number

  /**
   * How long before an unacked message goes again
   */
  public timeout: number

  /**
   * Earliest moment anything in flight could be due
   */
  public nextResendAt: number

  /**
   * Whether there's a round trip sample yet
   */
  private sampled: boolean

  /**
   * Times the wait has doubled since the last ack
   */
  private backoff: number

  /**
   * Timestamp of the last backoff doubling
   */
  private backedOffAt: number

  /**
   * Round trip samples added up since the round began
   */
  private roundRtt: number

  /**
   * Number of samples in roundRtt
   */
  private roundSamples: number

  /**
   * Mean round trip of the last busy round, or 0
   */
  private busyRtt: number

  /**
   * Lowest busy mean seen lately
   */
  private calmRtt: number

  /**
   * Lowest busy mean from the spell before
   */
  private calmRttOld: number

  /**
   * Timestamp of the last calmRtt rotation
   */
  private calmTurnedAt: number

  /**
   * Fresh RTT and timeout state
   */
  public constructor() {
    this.smoothed = 0
    this.variation = 0
    this.sampled = false
    this.timeout = 100
    this.backoff = 0
    this.backedOffAt = Number.NEGATIVE_INFINITY
    this.nextResendAt = Number.POSITIVE_INFINITY
    this.roundRtt = 0
    this.roundSamples = 0
    this.busyRtt = 0
    this.calmRtt = Number.POSITIVE_INFINITY
    this.calmRttOld = Number.POSITIVE_INFINITY
    this.calmTurnedAt = Number.NEGATIVE_INFINITY
  }

  /**
   * Whether the round trip is well above calm
   */
  public get delayed(): boolean {
    return this.busyRtt > this.calm * PeerRtt.delayRise
  }

  /**
   * Round trip of the path with nothing queued
   */
  private get calm(): number {
    return Math.min(this.calmRtt, this.calmRttOld)
  }

  /**
   * Current resend wait in ms
   */
  public wait(): number {
    return Math.min(PeerRtt.maxTimeout, this.timeout * 2 ** this.backoff)
  }

  /**
   * Clears exponential backoff after a fresh acknowledgement
   */
  public clearBackoff(): void {
    const previousWait = this.backoff > 0 ? this.wait() : 0
    this.backoff = 0
    if (previousWait > 0 && Number.isFinite(this.nextResendAt)) {
      this.nextResendAt -= previousWait - this.timeout
    }
  }

  /**
   * Doubles the resend wait after a timeout
   * @param now current time in ms
   * @param wait the wait that ran out
   */
  public backOff(now: number, wait: number): void {
    if (now - this.backedOffAt < wait || this.backoff >= 6) return

    this.backoff += 1
    this.backedOffAt = now
  }

  /**
   * Folds a round trip sample into the estimate, RFC 6298 style
   * @param rtt the sample in ms
   */
  public sample(rtt: number): void {
    if (this.sampled) {
      this.variation =
        0.75 * this.variation + 0.25 * Math.abs(this.smoothed - rtt)
      this.smoothed = 0.875 * this.smoothed + 0.125 * rtt
    } else {
      this.sampled = true
      this.smoothed = rtt
      this.variation = rtt / 2
    }

    this.roundRtt += rtt
    this.roundSamples += 1

    const previous = this.timeout
    this.timeout = Math.min(
      PeerRtt.maxTimeout,
      Math.max(30, this.smoothed + 4 * this.variation),
    )
    if (this.timeout < previous && Number.isFinite(this.nextResendAt)) {
      this.nextResendAt -= previous - this.timeout
    }
  }

  /**
   * Folds the round's samples into busy and calm baselines
   * @param now current time in ms
   */
  public gauge(now: number): boolean {
    const samples = this.roundSamples
    const mean = this.roundRtt / samples
    this.roundRtt = 0
    this.roundSamples = 0
    if (samples === 0) return false
    if (samples < PeerRtt.rttSample) {
      if (this.busyRtt === 0) this.calmRtt = Math.min(this.calmRtt, mean)
      return false
    }

    if (this.busyRtt === 0) this.calmRtt = mean
    this.busyRtt = mean
    if (now - this.calmTurnedAt > PeerRtt.calmSpan) {
      this.calmRttOld = this.calmRtt
      this.calmRtt = mean
      this.calmTurnedAt = now
    } else if (mean < this.calmRtt) {
      this.calmRtt = mean
    }

    return true
  }
}
