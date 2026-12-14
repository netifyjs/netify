import type {
  RuntimeTlsOptions,
  RuntimeWebSocketServer,
} from '../../../runtime/types/index.ts'
import type { WebSocketState } from '../../transport/index.ts'

/**
 * Extra hooks for WebSocketServer
 */
export type WebSocketReloadOptions = {
  /**
   * Starts a replacement server with updated TLS settings
   */
  readonly restart?: (
    tls: RuntimeTlsOptions,
  ) =>
    | RuntimeWebSocketServer<WebSocketState>
    | Promise<RuntimeWebSocketServer<WebSocketState>>

  /**
   * Active TLS settings used for rollback on failure
   */
  readonly tls?: RuntimeTlsOptions

  /**
   * Whether several listeners can bind the port together
   */
  readonly reusePort?: boolean

  /**
   * Invoked as the server stops accepting new upgrades
   */
  readonly onStop?: () => void
}
