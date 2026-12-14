import type { PacketAddress } from '../../../datagram/packet/index.ts'
import type { LaneOptions } from '../../lane/index.ts'

/**
 * Everything a peer needs to know, filled in by ReliableHandler
 */
export type PeerOptions = {
  /**
   * Where its packets go
   */
  readonly address: PacketAddress

  /**
   * Session id, or 0
   */
  readonly session: number

  /**
   * Random number the client picked for the handshake
   */
  readonly salt: number

  /**
   * Lane settings, the same on both ends
   */
  readonly lanes: readonly LaneOptions[]

  /**
   * Biggest packet it sends
   */
  readonly mtu: number

  /**
   * Reliable messages in flight per lane
   */
  readonly window: number

  /**
   * Send an empty packet after this long without sending anything
   */
  readonly keepalive: number

  /**
   * Biggest message after joining fragments
   */
  readonly maxMessageSize: number

  /**
   * Bytes waiting to go out before send starts throwing
   */
  readonly maxQueuedBytes: number

  /**
   * Sends of one message before giving up
   */
  readonly maxResends: number

  /**
   * Shrink the window on loss and grow it back on acks
   */
  readonly congestion: boolean

  /**
   * Most bytes per second sent to it, 0 for no limit
   */
  readonly maxSendRate: number

  /**
   * Paces new sends to the path
   */
  readonly pacing: boolean

  /**
   * Maximum inbound data packets per second from this peer, 0 for unlimited
   */
  readonly maxPacketsPerSecond?: number

  /**
   * Pre-decrypt bad packets per second tolerated from this peer, 64 by default
   */
  readonly maxBadPacketsPerSecond?: number

  /**
   * Authentication failures allowed before disconnecting this peer, 256 by default
   */
  readonly maxAuthFailures?: number
}
