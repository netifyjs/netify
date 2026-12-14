import type { ChannelOptions } from '../../../channel/index.ts'

/**
 * Channel options plus the TCP knobs a bootstrap applies
 */
export type SocketOptions = {
  /**
   * Turns Nagle off, defaults to true
   */
  readonly noDelay?: boolean

  /**
   * Turns on TCP keep-alive, off unless you ask
   */
  readonly keepAlive?: boolean

  /**
   * Milliseconds of silence before the connection is closed, off by default
   */
  readonly idleTimeout?: number

  /**
   * Milliseconds a new connection gets to send its first bytes, off by default
   */
  readonly firstReadTimeout?: number
} & ChannelOptions
