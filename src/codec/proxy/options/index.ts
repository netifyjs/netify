/**
 * Settings for ProxyProtocolHandler
 */
export type ProxyProtocolOptions = {
  /**
   * IPv4 or IPv6 addresses and CIDR ranges allowed to send PROXY headers
   */
  readonly trustedProxies: readonly string[]

  /**
   * Passes non-PROXY traffic through without failing, false by default
   */
  readonly optional?: boolean

  /**
   * Cap on header bytes including TLVs, 536 by default
   */
  readonly maxHeaderLength?: number

  /**
   * Milliseconds allowed for the PROXY header to finish, 5000 by default and 0 to disable
   */
  readonly headerTimeout?: number
}
