/**
 * Peer addresses extracted from a PROXY v1 or v2 header
 */
export type ProxyAddress = {
  /**
   * Client IP address, or empty for local checks
   */
  readonly sourceAddress: string

  /**
   * Client port, or 0 for local checks
   */
  readonly sourcePort: number

  /**
   * Proxy destination IP address, or empty for local checks
   */
  readonly destinationAddress: string

  /**
   * Proxy destination port, or 0 for local checks
   */
  readonly destinationPort: number

  /**
   * Protocol version that carried the header
   */
  readonly version: 1 | 2

  /**
   * True for v1 UNKNOWN and v2 LOCAL commands
   */
  readonly local: boolean
}
