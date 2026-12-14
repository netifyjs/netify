import type { ReliablePeer } from '../../peer/index.ts'

/**
 * User event for a connected peer
 * @class
 */
export class PeerConnected {
  /**
   * The new peer
   */
  public readonly peer: ReliablePeer

  /**
   * Wraps the peer
   * @param peer the new peer
   */
  public constructor(peer: ReliablePeer) {
    this.peer = peer
  }
}
