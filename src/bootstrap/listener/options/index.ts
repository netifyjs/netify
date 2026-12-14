import type { RuntimeTlsOptions } from '../../../runtime/types/index.ts'

/**
 * Extra hooks for ServerChannel
 */
export type ServerChannelOptions = {
  /**
   * Swaps TLS settings for future connections
   */
  readonly reloadTls?: (tls: RuntimeTlsOptions) => void | Promise<void>
}
