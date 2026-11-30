import { DuplexHandlerAdapter } from '../../../channel/handler/duplex/index.ts'
import { CorruptedFrameError } from '../error/index.ts'
import { WebSocketFrame } from '../frame/base/index.ts'
import { CloseWebSocketFrame } from '../frame/close/index.ts'
import { PingWebSocketFrame } from '../frame/ping/index.ts'
import { PongWebSocketFrame } from '../frame/pong/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'

/**
 * Shared WebSocket plumbing that answers pings and runs the close handshake
 * @class
 */
export abstract class WebSocketProtocolHandler extends DuplexHandlerAdapter {
  /**
   * Servers hang up right after sending close, clients wait for the server
   */
  private readonly closeAfterSending: boolean

  /**
   * Makes sure we only ever send one close frame
   */
  private closeSent: boolean

  /**
   * Sets the close behaviour for this side
   * @param closeAfterSending true on the server
   */
  protected constructor(closeAfterSending: boolean) {
    super()

    this.closeAfterSending = closeAfterSending
    this.closeSent = false
  }

  /**
   * Frames go to the frame logic, anything else to the subclass
   * @param context where frames go next
   * @param message a frame or a handshake message
   */
  public override channelRead(
    context: HandlerContext,
    message: unknown,
  ): void | Promise<void> {
    if (!(message instanceof WebSocketFrame)) {
      return this.readMessage(context, message)
    }

    if (message.isControl) return this.readControl(context, message)

    return context.fireChannelRead(message)
  }

  /**
   * Notes outbound close frames and drops any after the first
   * @param context where writes go
   * @param message anything heading out
   */
  public override write(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    if (!(message instanceof CloseWebSocketFrame)) return context.write(message)
    if (this.closeSent) return Promise.resolve()

    this.closeSent = true
    return this.sendClose(context, message)
  }

  /**
   * Passes all but a close on without a promise
   * @param context where writes go
   * @param message anything heading out
   */
  public writeSync(context: HandlerContext, message: unknown): boolean {
    if (message instanceof CloseWebSocketFrame) return false

    context.writeSync(message)
    return true
  }

  /**
   * Sends the close code a corrupt frame calls for and hangs up, then passes the error on
   * @param context the handler's context
   * @param error whatever went wrong upstream
   */
  public override async exceptionCaught(
    context: HandlerContext,
    error: unknown,
  ): Promise<void> {
    if (error instanceof CorruptedFrameError && !this.closeSent) {
      this.closeSent = true
      await context
        .writeAndFlush(new CloseWebSocketFrame(error.status))
        .catch((): undefined => undefined)
      await context.close()
    }

    await context.fireExceptionCaught(error)
  }

  /**
   * Deals with handshake traffic, which differs between client and server
   * @param context the handler's context
   * @param message anything that isn't a frame
   */
  protected abstract readMessage(
    context: HandlerContext,
    message: unknown,
  ): Promise<void>

  /**
   * Pongs pings, answers close and swallows pongs
   * @param context where data frames go
   * @param frame frame from the peer
   */
  private async readControl(
    context: HandlerContext,
    frame: WebSocketFrame,
  ): Promise<void> {
    if (frame instanceof PingWebSocketFrame) {
      await context.writeAndFlush(new PongWebSocketFrame(frame.content))
    } else if (frame instanceof CloseWebSocketFrame) {
      await this.answerClose(context, frame)
    } else if (!(frame instanceof PongWebSocketFrame)) {
      await context.fireChannelRead(frame)
    }
  }

  /**
   * Echoes the peer's close code unless we already sent one, then hangs up
   * @param context the handler's context
   * @param frame close the peer sent
   */
  private async answerClose(
    context: HandlerContext,
    frame: CloseWebSocketFrame,
  ): Promise<void> {
    if (!this.closeSent) {
      this.closeSent = true
      await context.writeAndFlush(new CloseWebSocketFrame(frame.statusCode))
    }

    await context.close()
  }

  /**
   * Writes the close frame, and hangs up as well on the server
   * @param context where the frame goes
   * @param frame close to send
   */
  private async sendClose(
    context: HandlerContext,
    frame: CloseWebSocketFrame,
  ): Promise<void> {
    await context.write(frame)

    if (this.closeAfterSending) await context.close()
  }
}
