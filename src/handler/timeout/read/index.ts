import { IdleStateHandler, type IdleStateEvent } from '../../idle/index.ts'
import { ReadTimeoutError } from '../error/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'

/**
 * Raises an error and closes the channel if nothing is read in time
 * @class
 */
export class ReadTimeoutHandler extends IdleStateHandler {
  /**
   * Set after the first timeout
   */
  private fired: boolean

  /**
   * Closes connections that go quiet
   * @param timeout how long reads can stay quiet, in ms
   */
  public constructor(timeout: number) {
    if (!Number.isFinite(timeout) || timeout <= 0) {
      throw new RangeError('Timeout is invalid')
    }

    super({ readerIdle: timeout })

    this.fired = false
  }

  /**
   * Fires a ReadTimeoutError then closes, ignoring writer idleness
   * @param context where the error gets fired from
   * @param event which side went idle
   */
  protected override channelIdle(
    context: HandlerContext,
    event: IdleStateEvent,
  ): void {
    if (this.fired || event.state !== 'reader') return
    this.fired = true

    context.fireExceptionCaught(new ReadTimeoutError())
    void context.close()
  }
}
