import type { ReliablePeer } from '../../peer/index.ts'
import type { DisconnectReason } from '../reason/index.ts'

/**
 * User event for a lost peer
 * @class
 */
export class PeerDisconnected {
  /**
   * The peer that left
   */
  public readonly peer: ReliablePeer

  /**
   * Why it left
   */
  public readonly reason: DisconnectReason

  /**
   * Wraps the peer and the reason
   * @param peer the peer that left
   * @param reason why it left
   */
  public constructor(peer: ReliablePeer, reason: DisconnectReason) {
    this.peer = peer
    this.reason = reason
  }
}
