import type { HandlerContext } from '../../../channel/context/index.ts'
import {
  type DisconnectReason,
  PeerConnected,
  PeerDisconnected,
} from '../../message/index.ts'
import type { ReliablePeer } from '../../peer/index.ts'
import type { PeerRegistry } from '../../registry/index.ts'
import type { RestingWheel } from '../wheel/index.ts'

/**
 * Brings peers in, lets them go and tells the pipeline
 * @class
 */
export class PeerLifecycle {
  /**
   * Known peers by address
   */
  private readonly registry: PeerRegistry

  /**
   * Peers the tick looks after
   */
  private readonly wheel: RestingWheel

  /**
   * @param registry known peers by address
   * @param wheel peers the tick looks after
   */
  public constructor(registry: PeerRegistry, wheel: RestingWheel) {
    this.registry = registry
    this.wheel = wheel
  }

  /**
   * Opens a peer whose handshake is done
   * @param peer the new peer
   * @param now current time in ms
   */
  public open(peer: ReliablePeer, now: number): void {
    peer.state = 'connected'
    peer.lastReceivedAt = now
    this.registry.add(peer)
    this.wheel.add(peer)
  }

  /**
   * Tells the pipeline about an open peer
   * @param context pipeline slot to tell
   * @param peer the new peer
   */
  public announce(context: HandlerContext, peer: ReliablePeer): void {
    context.fireUserEventTriggered(new PeerConnected(peer))
  }

  /**
   * Lets a peer go without a word
   * @param peer the peer
   */
  public forget(peer: ReliablePeer): void {
    peer.state = 'closed'
    this.registry.remove(peer)
    this.wheel.remove(peer)
  }

  /**
   * Lets a peer go and tells the pipeline
   * @param context pipeline slot to tell
   * @param peer the peer
   * @param reason why
   */
  public drop(
    context: HandlerContext,
    peer: ReliablePeer,
    reason: DisconnectReason,
  ): void {
    this.forget(peer)
    context.fireUserEventTriggered(new PeerDisconnected(peer, reason))
  }

  /**
   * Lets everyone go
   * @param context pipeline slot to tell
   */
  public clear(context: HandlerContext): void {
    const connected = [...this.registry.peers].filter(
      (peer: ReliablePeer): boolean => peer.state === 'connected',
    )
    for (const peer of this.registry.peers) peer.state = 'closed'
    this.registry.clear()
    this.wheel.clear()

    for (const peer of connected) {
      context.fireUserEventTriggered(new PeerDisconnected(peer, 'local'))
    }
  }
}
