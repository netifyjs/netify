import type { RuntimeTlsOptions } from '../../runtime/types/index.ts'

/**
 * What every connection thread needs to start listening
 */
export type ThreadSetup = {
  /**
   * Interface to bind
   */
  readonly hostname: string

  /**
   * Port to bind, 0 for any
   */
  readonly port: number

  /**
   * Certificates
   */
  readonly tls?: RuntimeTlsOptions

  /**
   * Bytes that may wait for one socket
   */
  readonly maxPendingBytes: number
}
