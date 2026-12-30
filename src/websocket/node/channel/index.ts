import { Channel } from '../../../channel/connection/index.ts'

/**
 * Raw connection under a WebSocket on Node
 * @class
 */
export class NodeWireChannel extends Channel {
  /**
   * Says nothing of its own
   */
  protected override greet(): void {
    return
  }

  /**
   * Leaves the news to the WebSocket on top
   */
  protected override announce(): void {
    return
  }
}
