/**
 * Buffered datagram received before the UDP adapter finished setup
 */
export type PendingNodeUdpDatagram = {
  /**
   * Received datagram bytes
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
