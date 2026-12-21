import type { PacketAddress } from '../../../datagram/packet/index.ts'
import type { LaneOptions } from '../../lane/index.ts'
import type { EncryptionOptions } from '../encryption/index.ts'
import type { ReliableRole } from '../role/index.ts'
import type { SimulateOptions } from '../simulate/index.ts'

/**
 * Settings for ReliableHandler
 */
export type ReliableOptions = {
  /**
   * Server waits for peers, client connects to one
   */
  readonly role: ReliableRole

  /**
   * Target server address for client connections
   */
  readonly server?: PacketAddress

  /**
   * Lane settings, the same on both ends, reliable ordered then unreliable by default
   */
  readonly lanes?: readonly LaneOptions[]

  /**
   * Biggest packet sent
   */
  readonly mtu?: number

  /**
   * Drop a peer after this many ms of silence, 10 seconds by default
   */
  readonly timeout?: number

  /**
   * Send an empty packet after this many ms without sending, 1 second by default
   */
  readonly keepalive?: number

  /**
   * How often resends, acks and timeouts are checked, 10 ms by default
   */
  readonly tick?: number

  /**
   * Longest a lone ack waits for company in ms, 1 by default
   */
  readonly ackDelay?: number

  /**
   * Peers allowed at once, 4096 by default
   */
  readonly maxPeers?: number

  /**
   * Peers allowed from one host, or one /64 for IPv6, 64 by default
   */
  readonly maxPeersPerAddress?: number

  /**
   * Biggest message after joining fragments, 256 KiB by default
   */
  readonly maxMessageSize?: number

  /**
   * Bytes queued per lane before send throws, each message counting 64 more, 4 MiB by default
   */
  readonly maxQueuedBytes?: number

  /**
   * Sends of one message before giving up on the peer, 64 by default
   */
  readonly maxResends?: number

  /**
   * Reliable messages in flight per lane, 1024 by default
   */
  readonly window?: number

  /**
   * Halve the window on loss and grow it back on acks, off by default
   */
  readonly congestion?: boolean

  /**
   * Bytes per second sent to each peer, no limit by default
   */
  readonly maxSendRate?: number

  /**
   * Paces new sends to the path's delivery rate
   */
  readonly pacing?: boolean

  /**
   * Encrypt data packets, both ends have to agree, off by default
   */
  readonly encryption?: boolean | EncryptionOptions

  /**
   * Fake loss and lag, off by default
   */
  readonly simulate?: SimulateOptions

  /**
   * Early admission filter checked on new remote addresses before issuing cookies
   */
  readonly admit?: (address: string) => boolean

  /**
   * Inbound data packets per second allowed per peer, 0 for unlimited
   */
  readonly maxPacketsPerSecond?: number

  /**
   * Forged packets before an encrypted peer is dropped, no limit by default
   */
  readonly maxAuthFailures?: number

  /**
   * Outbound stateless challenge packets per second across all peers, 0 for unlimited
   */
  readonly maxChallengesPerSecond?: number
}
