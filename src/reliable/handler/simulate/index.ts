/**
 * Fake network trouble for tests
 */
export type SimulateOptions = {
  /**
   * Share of packets dropped, 0 to 1
   */
  readonly loss?: number

  /**
   * Delay added to every packet in ms
   */
  readonly latency?: number

  /**
   * Most random delay in ms
   */
  readonly jitter?: number

  /**
   * Share of packets sent twice, 0 to 1
   */
  readonly duplicate?: number
}
