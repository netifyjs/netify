import type { IdleState } from '../tracker/index.ts'

/**
 * What userEventTriggered gets for a passed timeout
 * @class
 */
export class IdleStateEvent {
  /**
   * Tells you which timeout went off
   */
  public readonly state: IdleState

  /**
   * False on repeat events while the channel stays quiet
   */
  public readonly first: boolean

  /**
   * Built by IdleStateHandler, you shouldn't need to make these
   * @param state which timeout went off
   * @param first false for repeats since the last activity
   */
  public constructor(state: IdleState, first: boolean) {
    this.state = state
    this.first = first
  }
}
