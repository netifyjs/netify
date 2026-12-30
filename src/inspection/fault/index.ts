import type { ConnectionSource } from '../connection/index.ts'

/**
 * An error nobody handled on a connection
 */
export type ConnectionFault = {
  /**
   * The connection
   */
  readonly source: ConnectionSource

  /**
   * Whatever was thrown
   */
  readonly error: unknown
}
