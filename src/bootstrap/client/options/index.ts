import type { RuntimeTlsOptions } from '../../../runtime/types/index.ts'
import type { SocketOptions } from '../../dispatcher/index.ts'

/**
 * Socket settings for a client, TLS included
 */
export type ClientOptions = {
  /**
   * TLS settings, true for runtime defaults
   */
  readonly tls?: RuntimeTlsOptions | boolean

  /**
   * Milliseconds to wait for the connection to open, off by default
   */
  readonly connectTimeout?: number
} & SocketOptions
