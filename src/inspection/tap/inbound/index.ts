import type { HandlerContext } from '../../../channel/context/slot/index.ts'
import { InboundHandlerAdapter } from '../../../channel/handler/inbound/index.ts'
import type { ByteJournal } from '../../journal/index.ts'

/**
 * Writes down what comes in and passes it on
 * @class
 */
export class InboundTap extends InboundHandlerAdapter {
  /**
   * Name it goes by in the pipeline
   */
  public static readonly handlerName: string = 'netify:tap'

  /**
   * Where it writes
   */
  protected readonly journal: ByteJournal

  /**
   * @param journal where it writes
   */
  public constructor(journal: ByteJournal) {
    super()

    this.journal = journal
  }

  /**
   * Writes a message down
   * @param context pipeline slot
   * @param message what came in
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    this.journal.add('in', message)
    context.fireChannelRead(message)
  }
}
