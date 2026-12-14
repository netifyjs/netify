import { ByteBuf } from '../../../../buffer/index.ts'
import { WebSocketFrame } from '../../../../codec/websocket/frame/base/index.ts'
import { BinaryWebSocketFrame } from '../../../../codec/websocket/frame/binary/index.ts'
import { ContinuationWebSocketFrame } from '../../../../codec/websocket/frame/continuation/index.ts'
import { PingWebSocketFrame } from '../../../../codec/websocket/frame/ping/index.ts'
import { PongWebSocketFrame } from '../../../../codec/websocket/frame/pong/index.ts'
import { TextWebSocketFrame } from '../../../../codec/websocket/frame/text/index.ts'
import { DatagramPacket } from '../../../../datagram/packet/index.ts'

/**
 * Measures and detaches outbound messages held by traffic shaping
 * @class
 */
export class ShapedMessage {
  /**
   * Shared singleton instance
   */
  public static readonly shared: ShapedMessage = new ShapedMessage()

  /**
   * Prevents external instantiation
   */
  private constructor() {
    return
  }

  /**
   * Size of a message as it goes out
   * @param message outbound message
   */
  public sizeOf(message: unknown): number {
    if (message instanceof ByteBuf) return message.readableBytes
    if (message instanceof Uint8Array) return message.length
    if (typeof message === 'string') return Buffer.byteLength(message)
    if (message instanceof DatagramPacket) return message.content.readableBytes
    if (message instanceof TextWebSocketFrame && !message.hasContent) {
      const cached = message.textByteLength
      return cached >= 0 ? cached : Buffer.byteLength(message.rawText ?? '')
    }

    if (message instanceof WebSocketFrame) return message.content.readableBytes

    return 0
  }

  /**
   * Copies or detaches pooled and borrowed buffers held past the current read
   * @param message outbound message being held
   */
  public detach(message: unknown): unknown {
    if (message instanceof ByteBuf) {
      return message.sharesBacking ? message.copy() : message.detach()
    }

    if (message instanceof DatagramPacket) {
      if (!message.content.pooled && !message.content.sharesBacking) {
        return message
      }

      return new DatagramPacket(
        message.content.copy(),
        message.recipient,
        message.sender,
      )
    }

    if (message instanceof TextWebSocketFrame) {
      return new TextWebSocketFrame(message.text(), message.finalFragment)
    }

    if (message instanceof BinaryWebSocketFrame) {
      if (!message.content.pooled && !message.content.sharesBacking) {
        return message
      }

      return new BinaryWebSocketFrame(
        message.content.copy(),
        message.finalFragment,
      )
    }

    if (message instanceof WebSocketFrame && message.hasContent) {
      if (message.content.pooled || message.content.sharesBacking) {
        const copied = message.content.copy()
        if (message instanceof ContinuationWebSocketFrame) {
          return new ContinuationWebSocketFrame(copied, message.finalFragment)
        }

        if (message instanceof PingWebSocketFrame) {
          return new PingWebSocketFrame(copied)
        }

        if (message instanceof PongWebSocketFrame) {
          return new PongWebSocketFrame(copied)
        }
      }

      message.content.detach()
    }

    return message
  }
}
