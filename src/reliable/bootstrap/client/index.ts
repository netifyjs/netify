import type { DatagramChannel } from '../../../datagram/channel/index.ts'
import type { ReliableHandler } from '../../handler/index.ts'
import type { ReliablePeer } from '../../peer/index.ts'

/**
 * A connected reliable client
 */
export type ReliableClient = {
  /**
   * The UDP channel
   */
  readonly channel: DatagramChannel

  /**
   * The reliable handler on it
   */
  readonly handler: ReliableHandler

  /**
   * The server
   */
  readonly peer: ReliablePeer
}
