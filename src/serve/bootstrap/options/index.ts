import type { RuntimeTlsOptions } from '../../../runtime/types/index.ts'
import type { UpgradeHandler } from '../../gate/index.ts'

/**
 * How the native server behaves
 */
export type WebSocketBootstrapOptions = {
  /**
   * Path that upgrades, or any
   */
  readonly path?: string

  /**
   * Certificates for wss
   */
  readonly tls?: RuntimeTlsOptions

  /**
   * Shares the port across processes
   */
  readonly reusePort?: boolean

  /**
   * Open connections allowed at once, extras get a 503
   */
  readonly maxConnections?: number

  /**
   * Open connections allowed from one IP, extras get a 429
   */
  readonly maxConnectionsPerAddress?: number

  /**
   * Biggest message a client may send, 1 MiB by default
   */
  readonly maxPayloadLength?: number

  /**
   * Seconds of silence before an idle socket closes, 120 by default
   */
  readonly idleTimeout?: number

  /**
   * Bytes queued per socket before messages drop, 16 MiB by default
   */
  readonly backpressureLimit?: number

  /**
   * Bytes held for a socket before topics queue here, 1 MiB by default
   */
  readonly parkLimit?: number

  /**
   * Close a socket that goes past backpressureLimit, off by default
   */
  readonly closeOnBackpressureLimit?: boolean

  /**
   * Compress messages with permessage-deflate on Bun, off by default
   */
  readonly perMessageDeflate?: boolean

  /**
   * Ping idle sockets, on by default
   */
  readonly sendPings?: boolean

  /**
   * Checks each request before the upgrade
   */
  readonly upgrade?: UpgradeHandler

  /**
   * Pass pings and pongs to the pipeline as frames, off by default
   */
  readonly controlFrames?: boolean

  /**
   * Reuses each channel's binary frame once channelRead returns, true by default
   */
  readonly pooled?: boolean
}
