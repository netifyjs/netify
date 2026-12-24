import type { ProbedThread } from '../../../../inspection/thread/index.ts'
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
  stop(closeActiveConnections?: boolean): void | Promise<void>

  /**
   * Swaps TLS credentials in place
   * @param tls replacement certificates
   */
  readonly reloadTls?:
    ((tls: RuntimeTlsOptions) => void | Promise<void>) | undefined

  /**
   * How the threads that hold its connections are doing, if it has any
   */
  threads?(): readonly ProbedThread[]
}
