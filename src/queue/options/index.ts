/**
 * Settings for a circular queue
 */
export type RingQueueOptions = {
  /**
   * Starting slot count, rounded up to a power of two
   */
  readonly initialCapacity?: number
}
