import { ByteBuf } from '../../../buffer/index.ts'
import { BinaryWebSocketFrame } from '../../../codec/websocket/frame/binary/index.ts'
import { TextWebSocketFrame } from '../../../codec/websocket/frame/text/index.ts'
import { DatagramPacket } from '../../../udp/packet/index.ts'

/**
 * Message held across asynchronous deferral and whether it needs release
 */
export type PreservedMessage = {
  /**
   * Message to deliver or pass to the pool
   */
  readonly value: unknown

  /**
   * Whether value holds an extra pooled reference
   */
  readonly retained: boolean
}

/**
 * Retains, copies and releases pooled inbound messages across worker deferral
 * @class
 */
export class MessageRetainer {
  /**
   * Shared singleton instance
   */
  public static readonly shared: MessageRetainer = new MessageRetainer()

  /**
   * Prevents external instantiation
   */
  private constructor() {
    return
  }

  /**
   * Keeps a pooled or borrowed message valid across asynchronous deferral
   * @param message inbound message being queued or offloaded
   */
  public preserve(message: unknown): PreservedMessage {
    if (message instanceof ByteBuf) {
      if (message.sharesBacking) {
        return { value: message.copy(), retained: false }
      }

      if (message.pooled) {
        message.retain()
        return { value: message, retained: true }
      }

      return { value: message, retained: false }
    }

    if (message instanceof TextWebSocketFrame) {
      return {
        value: new TextWebSocketFrame(message.text(), message.finalFragment),
        retained: false,
      }
    }

    if (message instanceof BinaryWebSocketFrame) {
      if (message.content.sharesBacking) {
        return {
          value: new BinaryWebSocketFrame(
            message.content.copy(),
            message.finalFragment,
          ),
          retained: false,
        }
      }

      if (message.content.pooled) {
        message.content.retain()
        return { value: message, retained: true }
      }

      return { value: message, retained: false }
    }

    if (message instanceof DatagramPacket) {
      if (message.content.sharesBacking) {
        return {
          value: new DatagramPacket(
            message.content.copy(),
            message.recipient,
            message.sender,
          ),
          retained: false,
        }
      }

      if (message.content.pooled) {
        message.content.retain()
        return { value: message, retained: true }
      }

      return { value: message, retained: false }
    }

    return { value: message, retained: false }
  }

  /**
   * Releases a pooled message retained by preserve
   * @param value retained message
   */
  public release(value: unknown): void {
    if (value instanceof ByteBuf) {
      value.release()
      return
    }

    if (value instanceof BinaryWebSocketFrame) {
      value.content.release()
      return
    }

    if (value instanceof DatagramPacket) {
      value.content.release()
    }
  }
}
