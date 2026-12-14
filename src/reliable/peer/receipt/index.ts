/**
 * What a peer made of a data packet
 */
export const Receipt = {
  /**
   * Read and counted for an ack
   */
  taken: 0,
  /**
   * Duplicate or stale
   */
  stale: 1,
  /**
   * Replayed sealed packet
   */
  replayed: 2,
  /**
   * Forged or malformed
   */
  malformed: 3,
  /**
   * Valid but its lane was full
   */
  refused: 4,
} as const
