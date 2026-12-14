/**
 * Buffered datagram received before the UDP adapter finished setup
 */
export type PendingBunUdpDatagram = {
  /**
   * Copied datagram bytes
   */
  readonly bytes: Uint8Array

  /**
   * Sender port
   */
  readonly port: number

  /**
   * Sender address
   */
  readonly address: string
}
