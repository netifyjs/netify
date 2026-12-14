import type { RuntimeTlsOptions } from '../../../runtime/types/index.ts'

/**
 * How the listening socket itself behaves
 */
export type ServerOptions = {
  /**
   * Certificates for TLS
   */
  readonly tls?: RuntimeTlsOptions

  /**
   * Lets several processes share the port, which is what Cluster relies on
   */
  readonly reusePort?: boolean

  /**
   * Open connections allowed at once, extras get hung up on straight away
   */
  readonly maxConnections?: number

  /**
   * Open connections allowed from one IP or IPv6 /64, stops a single host hogging the server
   */
  readonly maxConnectionsPerAddress?: number

  /**
   * Milliseconds a TLS handshake may take, 10 seconds by default and 0 for no limit
   */
  readonly handshakeTimeout?: number

  /**
   * Decides whether to accept a socket before allocating a channel
   */
  readonly admit?: (address: string) => boolean
}
