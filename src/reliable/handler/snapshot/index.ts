/**
 * Running totals for one handler
 */
export type HandlerSnapshot = {
  /**
   * Peers connected right now
   */
  readonly peers: number

  /**
   * Connects turned away
   */
  readonly handshakesRefused: number

  /**
   * Malformed packets dropped
   */
  readonly malformed: number

  /**
   * Replayed sealed packets dropped
   */
  readonly replayed: number

  /**
   * Duplicates and strays dropped
   */
  readonly stale: number
}
