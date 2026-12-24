import type { HandlerContext } from '../../../channel/context/slot/index.ts'
import { InboundTap } from '../../../inspection/tap/inbound/index.ts'
import type { ByteJournal } from '../../../inspection/journal/index.ts'
import { ReliableMessage } from '../../message/index.ts'
import type { ReliablePeer } from '../../peer/index.ts'

/**
 * Writes down what one peer sends and passes everything on
 * @class
 */
export class PeerTap extends InboundTap {
  /**
   * Whose messages it writes down
   */
  private readonly peer: ReliablePeer

  /**
   * @param journal where it writes
   * @param peer whose messages it writes down
   */
  public constructor(journal: ByteJournal, peer: ReliablePeer) {
    super(journal)

    this.peer = peer
  }

  /**
   * Writes a message of the peer down
   * @param context pipeline slot
   * @param message what came in
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    if (message instanceof ReliableMessage && message.peer === this.peer) {
      this.journal.add('in', message.content)
    }

    context.fireChannelRead(message)
  }
}
