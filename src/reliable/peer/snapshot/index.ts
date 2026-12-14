import type { PeerStats } from '../stats/index.ts'

/**
 * Snapshot of one peer
 */
export type PeerSnapshot = Readonly<PeerStats> & {
  /**
   * Messages waiting to go out
   */
  readonly queued: number

  /**
   * Reliable messages awaiting an ack
   */
  readonly inFlight: number

  /**
   * Smoothed round trip in ms
   */
  readonly rtt: number

  /**
   * Reliable messages each lane may have in flight
   */
  readonly window: number

  /**
   * Bytes pacing allows in flight
   */
  readonly flightLimit: number
}
