import type { RuntimeTlsOptions } from '../../tls/options/index.ts'
import type { RuntimeWebSocketHandler } from '../handler/index.ts'
import type { RuntimeWebSocketServer } from '../server/index.ts'

/**
 * Options for starting a WebSocket HTTP server
 */
export type RuntimeServeWebSocketOptions<T = unknown> = {
  /**
   * Interface to bind
   */
  readonly hostname?: string | undefined

  /**
   * Port to bind, 0 for any free port
   */
  readonly port: number

  /**
   * Whether multiple servers may share the port
   */
  readonly reusePort?: boolean | undefined

  /**
   * TLS configuration for wss
   */
  readonly tls?: RuntimeTlsOptions | undefined

  /**
   * Handles incoming HTTP requests
   * @param request incoming request
   * @param server owning server
   */
  readonly fetch: (
    request: Request,
    server: RuntimeWebSocketServer<T>,
  ) => Response | undefined | Promise<Response | undefined>

  /**
   * WebSocket protocol settings and lifecycle callbacks
   */
  readonly websocket: RuntimeWebSocketHandler<T>

  /**
   * Hears about faults in the callbacks and the listener
   * @param error what went wrong
   */
  readonly onError?: ((error: unknown) => void) | undefined
}
