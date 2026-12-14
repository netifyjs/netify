import { ByteBuf } from '../../../buffer/index.ts'
import type { ReliablePeer } from '../../peer/index.ts'

/**
 * A whole message from a peer, or one to send to it
 * @class
 */
export class ReliableMessage {
  /**
   * Who it's from, or who it's for
   */
  public readonly peer: ReliablePeer

  /**
   * Lane number it travels on
   */
  public readonly lane: number

  /**
   * The bytes
   */
  public readonly content: ByteBuf

  /**
   * Strings and raw bytes get wrapped in a ByteBuf for you
   * @param peer who it's from or for
   * @param lane lane number
   * @param content the bytes
   */
  public constructor(
    peer: ReliablePeer,
    lane: number,
    content: ByteBuf | Uint8Array | string,
  ) {
    this.peer = peer
    this.lane = lane
    this.content =
      content instanceof ByteBuf
        ? content
        : typeof content === 'string'
          ? ByteBuf.fromString(content)
          : ByteBuf.wrap(content)
  }

  /**
   * Sends something back on the same lane
   * @param content what to send
   */
  public reply(content: ByteBuf | Uint8Array | string): void {
    this.peer.send(this.lane, content)
  }
}
