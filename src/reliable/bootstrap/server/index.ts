import type { DatagramChannel } from '../../../datagram/channel/index.ts'
import type { ReliableHandler } from '../../handler/index.ts'

/**
 * A bound reliable server
 */
export type ReliableServer = {
  /**
   * The UDP channel
   */
  readonly channel: DatagramChannel

  /**
   * The reliable handler on it
   */
  readonly handler: ReliableHandler
}
