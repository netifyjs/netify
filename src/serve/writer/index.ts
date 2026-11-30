import { ByteBuf } from '../../buffer/index.ts'
import type { HandlerContext } from '../../channel/context/index.ts'
import { OutboundHandlerAdapter } from '../../channel/handler/outbound/index.ts'
import { resolved } from '../../channel/resolved/index.ts'
import { BinaryWebSocketFrame } from '../../codec/websocket/frame/binary/index.ts'
import { CloseWebSocketFrame } from '../../codec/websocket/frame/close/index.ts'
import { PingWebSocketFrame } from '../../codec/websocket/frame/ping/index.ts'
import { PongWebSocketFrame } from '../../codec/websocket/frame/pong/index.ts'
import { TextWebSocketFrame } from '../../codec/websocket/frame/text/index.ts'
import type { WebSocketChannel } from '../channel/index.ts'
import type { OutgoingMessage } from '../outbox/index.ts'

/**
 * First in the pipeline, hands frames, bytes and strings straight to the native socket
 * @class
 */
export class WebSocketFrameWriter extends OutboundHandlerAdapter {
  /**
   * The channel whose socket gets the writes
   */
  private readonly channel: WebSocketChannel

  /**
   * Takes the channel
   * @param channel the channel
   */
  public constructor(channel: WebSocketChannel) {
    super()

    this.channel = channel
  }

  /**
   * Sends a frame, bytes or a string, anything else goes on to the head
   * @param context where anything else goes
   * @param message what's being sent
   */
  public override write(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    const outgoing = WebSocketFrameWriter.outgoingOf(message)
    if (outgoing === null) return context.write(message)

    switch (this.channel.sendNative(outgoing)) {
      case 'full':
        return Promise.reject(new Error('Write queue is full'))
      case 'closed':
        return Promise.reject(new Error('Channel is closed'))
      default:
        return resolved
    }
  }

  /**
   * Sends binary straight to the socket, false for anything else
   * @param context where a full queue is reported
   * @param message what's being sent
   */
  public writeSync(context: HandlerContext, message: unknown): boolean {
    let bytes: Uint8Array
    if (message instanceof ByteBuf) bytes = message.toUint8Array()
    else if (message instanceof BinaryWebSocketFrame) {
      bytes = message.content.toUint8Array()
    } else if (message instanceof Uint8Array) bytes = message
    else return false

    if (this.channel.sendBinary(bytes) === 'full') {
      void context.fireExceptionCaught(new Error('Write queue is full'))
    }

    return true
  }

  /**
   * Turns a frame, bytes or a string into something the socket can send, or null
   * @param message what's being sent
   */
  private static outgoingOf(message: unknown): OutgoingMessage | null {
    if (message instanceof BinaryWebSocketFrame) {
      return { kind: 'binary', bytes: message.content.toUint8Array() }
    }

    if (message instanceof ByteBuf) {
      return { kind: 'binary', bytes: message.toUint8Array() }
    }

    if (message instanceof Uint8Array) return { kind: 'binary', bytes: message }
    if (typeof message === 'string') return { kind: 'text', text: message }
    if (message instanceof TextWebSocketFrame) {
      return { kind: 'text', text: message.text() }
    }

    if (message instanceof CloseWebSocketFrame) {
      return {
        kind: 'close',
        code: message.statusCode ?? 1000,
        reason: message.reasonText,
      }
    }

    if (message instanceof PingWebSocketFrame) {
      return { kind: 'ping', bytes: message.content.toUint8Array() }
    }

    if (message instanceof PongWebSocketFrame) {
      return { kind: 'pong', bytes: message.content.toUint8Array() }
    }

    return null
  }

  /**
   * Flushes parked bytes
   * @param context where the flush carries on
   */
  public override flush(context: HandlerContext): Promise<void> {
    return this.channel.unflushedBytes > 0 ? context.flush() : resolved
  }
}
