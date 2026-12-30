import type { HandlerContext } from '../../../channel/context/index.ts'
import {
  type DisconnectReason,
  PeerConnected,
  PeerDisconnected,
} from '../../message/index.ts'
import type { PeerEngine } from '../../peer/index.ts'
import type { PeerRegistry } from '../../registry/index.ts'
import type { CloseCause } from '../../../inspection/closed/index.ts'
import { News } from '../../../news/index.ts'
import type { RestingWheel } from '../wheel/index.ts'

/**
 * Brings peers in, lets them go and tells the pipeline
 * @class
 */
export class PeerLifecycle {
  /**
   * What each reason counts as
   */
  private static readonly causes: Readonly<
    Record<DisconnectReason, CloseCause>
  > = {
    closed: 'peer',
    timeout: 'timeout',
    resends: 'resends',
    local: 'server',
  }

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
   * @param engine the new peer
   * @param now current time in ms
   */
  public open(engine: PeerEngine, now: number): void {
    engine.state = 'connected'
    engine.lastReceivedAt = now
    this.registry.add(engine)
    News.shared.opened(engine.peer)
    this.wheel.add(engine)
  }

  /**
   * Tells the pipeline about an open peer
   * @param context pipeline slot to tell
   * @param engine the new peer
   */
  public announce(context: HandlerContext, engine: PeerEngine): void {
    context.fireUserEventTriggered(new PeerConnected(engine.peer))
  }

  /**
   * Lets a peer go without a word
   * @param engine the peer
   */
  public forget(engine: PeerEngine): void {
    engine.state = 'closed'
    this.registry.remove(engine)
    this.wheel.remove(engine)
  }

  /**
   * Lets a peer go and tells the pipeline
   * @param context pipeline slot to tell
   * @param engine the peer
   * @param reason why
   */
  public drop(
    context: HandlerContext,
    engine: PeerEngine,
    reason: DisconnectReason,
  ): void {
    News.shared.closed(engine.peer, PeerLifecycle.causes[reason])
    this.forget(engine)
    context.fireUserEventTriggered(new PeerDisconnected(engine.peer, reason))
  }

  /**
   * Lets everyone go
   * @param context pipeline slot to tell
   */
  public clear(context: HandlerContext): void {
    const connected = [...this.registry.engines].filter(
      (engine: PeerEngine): boolean => engine.state === 'connected',
    )
    for (const engine of connected) News.shared.closed(engine.peer, 'server')
    for (const engine of this.registry.engines) engine.state = 'closed'
    this.registry.clear()
    this.wheel.clear()

    for (const engine of connected) {
      context.fireUserEventTriggered(new PeerDisconnected(engine.peer, 'local'))
    }
  }
}
