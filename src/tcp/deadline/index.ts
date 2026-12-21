import type { HandlerContext } from '../../channel/context/index.ts'
import { InboundHandlerAdapter } from '../../channel/handler/inbound/index.ts'
import type { RuntimeTimeout } from '../../runtime/types/index.ts'

/**
 * Hangs up on a connection that sends nothing in time, then steps aside
 * @class
 */
export class FirstReadHandler extends InboundHandlerAdapter {
  /**
   * Name it sits under in the pipeline
   */
  public static readonly handlerName: string = 'firstRead'

  /**
   * Milliseconds the peer gets
   */
  private readonly timeout: number

  /**
   * Running clock, or null
   */
  private timer: RuntimeTimeout | null

  /**
   * @param timeout milliseconds the peer gets to send something
   */
  public constructor(timeout: number) {
    super()

    this.timeout = timeout
    this.timer = null
  }

  /**
   * Starts the clock
   * @param context its slot
   */
  public override channelActive(context: HandlerContext): void {
    this.timer = setTimeout((): void => {
      this.timer = null
      context.pipeline.logger.debug(
        { channel: context.channel.id },
        'Connection sent nothing',
      )
      void context.channel.abort()
    }, this.timeout)
    this.timer.unref()

    context.fireChannelActive()
  }

  /**
   * Stops the clock and leaves the pipeline
   * @param context its slot
   * @param message the first read
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    this.stop()
    context.pipeline.remove(context.name)
    context.fireChannelRead(message)
  }

  /**
   * Stops the clock
   * @param context its slot
   */
  public override channelInactive(context: HandlerContext): void {
    this.stop()
    context.fireChannelInactive()
  }

  /**
   * Clears the clock on removal
   */
  public handlerRemoved(): void {
    this.stop()
  }

  /**
   * Clears the timer
   */
  private stop(): void {
    if (this.timer === null) return

    clearTimeout(this.timer)
    this.timer = null
  }
}
