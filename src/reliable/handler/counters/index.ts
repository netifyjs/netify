import { Receipt } from '../../peer/index.ts'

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

/**
 * Shared drop and refusal counters for one ReliableHandler
 * @class
 */
export class HandlerCounters {
  /**
   * Connects turned away so far
   */
  public handshakesRefused: number

  /**
   * Malformed packets so far
   */
  public malformed: number

  /**
   * Replays dropped so far
   */
  public replayed: number

  /**
   * Duplicates and strays so far
   */
  public stale: number

  /**
   * Starts all counters at zero
   */
  public constructor() {
    this.handshakesRefused = 0
    this.malformed = 0
    this.replayed = 0
    this.stale = 0
  }

  /**
   * Counts a packet the peer refused
   * @param receipt what the peer made of it
   */
  public count(receipt: number): void {
    if (receipt === Receipt.stale) this.stale += 1
    else if (receipt === Receipt.replayed) this.replayed += 1
    else if (receipt === Receipt.malformed) this.malformed += 1
  }

  /**
   * Builds a snapshot with the current peer count
   * @param peers active peer count
   */
  public snapshot(peers: number): HandlerSnapshot {
    const snapshot: HandlerSnapshot = {
      peers,
      handshakesRefused: this.handshakesRefused,
      malformed: this.malformed,
      replayed: this.replayed,
      stale: this.stale,
    }

    return snapshot
  }
}
