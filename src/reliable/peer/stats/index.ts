/**
 * Running counters for one peer
 */
export type PeerStats = {
  /**
   * Packets sent
   */
  packetsSent: number

  /**
   * Packets received
   */
  packetsReceived: number

  /**
   * Reliable messages sent again
   */
  resends: number

  /**
   * Bytes sent
   */
  bytesSent: number

  /**
   * Bytes received
   */
  bytesReceived: number
}
