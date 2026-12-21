import type { HandlerContext } from '../../../channel/context/index.ts'
import { DuplexHandlerAdapter } from '../../../channel/handler/duplex/index.ts'
import { CorruptedFrameError } from '../error/frame/index.ts'
import { WebSocketFrame } from '../frame/frame/index.ts'
import { CloseWebSocketFrame } from '../frame/close/index.ts'
import { PingWebSocketFrame } from '../frame/ping/index.ts'
import { PongWebSocketFrame } from '../frame/pong/index.ts'

/**
 * Shared behaviour options for WebSocketProtocolHandler
 */
export type WebSocketProtocolOptions = {
  /**
   * Automatically reply to Ping frames with Pong, true by default
   */
  readonly autoPong?: boolean
}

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
   * Whether incoming pings get automatic pong replies
   */
  private readonly autoPong: boolean

  /**
   * Whether a close frame went out already
   */
  private closeSent: boolean

  /**
   * Sets the close and ping behaviour for this side
   * @param closeAfterSending true on the server
   * @param options optional ping handling settings
   */
  protected constructor(
    closeAfterSending: boolean,
    options: WebSocketProtocolOptions = {},
  ) {
    super()

    this.closeAfterSending = closeAfterSending
    this.autoPong = options.autoPong ?? true
    this.closeSent = false
  }

  /**
   * Frames go to the frame logic, anything else to the subclass
   * @param context where frames go next
   * @param message a frame or a handshake message
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    if (!(message instanceof WebSocketFrame)) {
      this.readMessage(context, message)
      return
    }

    if (message.isControl) {
      this.readControl(context, message)
      return
    }

    context.fireChannelRead(message)
  }

  /**
   * Notes outbound close frames and drops any after the first
   * @param context where writes go
   * @param message anything heading out
   */
  public override write(context: HandlerContext, message: unknown): void {
    if (!(message instanceof CloseWebSocketFrame)) {
      context.write(message)
      return
    }

    if (this.closeSent) return

    this.closeSent = true
    context.write(message)
    if (this.closeAfterSending) void context.close()
  }

  /**
   * Sends the close code a corrupt frame calls for and hangs up, then passes the error on
   * @param context the handler's context
   * @param error whatever went wrong upstream
   */
  public override exceptionCaught(
    context: HandlerContext,
    error: unknown,
  ): void {
    if (error instanceof CorruptedFrameError && !this.closeSent) {
      this.closeSent = true
      context.writeAndFlush(new CloseWebSocketFrame(error.status))
      void context.close()
    }

    context.fireExceptionCaught(error)
  }

  /**
   * Deals with handshake traffic, which differs between client and server
   * @param context the handler's context
   * @param message anything that isn't a frame
   */
  protected abstract readMessage(
    context: HandlerContext,
    message: unknown,
  ): void

  /**
   * Pongs pings, answers close and swallows pongs
   * @param context where data frames go
   * @param frame frame from the peer
   */
  private readControl(context: HandlerContext, frame: WebSocketFrame): void {
    if (frame instanceof PingWebSocketFrame) {
      if (!this.autoPong) {
        context.fireChannelRead(frame)
      } else if (!this.closeSent && context.channel.isWritable) {
        context.writeAndFlush(new PongWebSocketFrame(frame.content))
      }
    } else if (frame instanceof CloseWebSocketFrame) {
      this.answerClose(context, frame)
    } else if (!(frame instanceof PongWebSocketFrame)) {
      context.fireChannelRead(frame)
    }
  }

  /**
   * Echoes the peer's close code unless one went out already, then hangs up
   * @param context the handler's context
   * @param frame close the peer sent
   */
  private answerClose(
    context: HandlerContext,
    frame: CloseWebSocketFrame,
  ): void {
    if (!this.closeSent) {
      this.closeSent = true
      context.writeAndFlush(new CloseWebSocketFrame(frame.statusCode))
    }

    void context.close()
  }
}
