/**
 * Remote peer bound to a connected UDP socket
 */
export type RuntimeUdpRemoteAddress = {
  /**
   * Peer IP address
   */
  readonly address: string

  /**
   * Peer port number
   */
  readonly port: number
}
