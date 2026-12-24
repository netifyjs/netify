import type { LinkListeners, ShardEventMap } from '../../listeners/index.ts'

/**
 * What happens to a link and the shards around it
 * @class
 */
export class ShardEvents {
  /**
   * Listeners the link calls
   */
  private readonly listeners: LinkListeners

  /**
   * @param listeners listeners the link calls
   */
  public constructor(listeners: LinkListeners) {
    this.listeners = listeners
  }

  /**
   * Calls back each time an event happens
   * @param name the event
   * @param listener told about it
   */
  public on<Name extends keyof ShardEventMap>(
    name: Name,
    listener: ShardEventMap[Name],
  ): void {
    this.listeners[name].add(listener)
  }

  /**
   * Stops calling a listener
   * @param name the event
   * @param listener one given to on
   */
  public off<Name extends keyof ShardEventMap>(
    name: Name,
    listener: ShardEventMap[Name],
  ): void {
    this.listeners[name].delete(listener)
  }
}
