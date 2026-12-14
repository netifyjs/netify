import type { RuntimeTlsOptions } from '../../tls/options/index.ts'

/**
 * Active stream server handle returned by listen
 */
export type RuntimeListener = {
  /**
   * Bound interface or socket path
   */
  readonly hostname: string

  /**
   * Bound port number, or 0 for Unix sockets
   */
  readonly port: number

  /**
   * Stops accepting connections
   * @param closeActiveConnections drop open sockets as well
   */
  stop(closeActiveConnections?: boolean): void

  /**
   * Swaps TLS credentials in place
   * @param tls replacement certificates
   */
  readonly reloadTls?: ((tls: RuntimeTlsOptions) => void) | undefined
}
