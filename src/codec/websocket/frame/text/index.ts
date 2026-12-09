import { WebSocketFrame, type FrameSource } from '../base/index.ts'
import { WebSocketOpcode } from '../opcode/index.ts'

/**
 * Text message, or the first fragment of one
 * @class
 */
export class TextWebSocketFrame extends WebSocketFrame {
  /**
   * Builds a text frame, unfragmented unless told otherwise
   * @param content text or UTF-8 bytes
   * @param finalFragment false if continuation frames follow
   */
  public constructor(content: FrameSource = '', finalFragment = true) {
    super(content, finalFragment)
  }

  /**
   * Rebinds an existing text frame to a fresh string and its UTF-8 byte length
   * @param text replacement text
   * @param byteLength UTF-8 byte length of text
   * @param target frame instance to reuse
   */
  public static wrapInto(
    text: string,
    byteLength: number,
    target: TextWebSocketFrame,
  ): TextWebSocketFrame {
    target.resetText(text, byteLength)
    return target
  }

  /**
   * Always 0x1
   */
  public get opcode(): number {
    return WebSocketOpcode.TEXT
  }

  /**
   * Text it came from, or the payload as UTF-8
   */
  public text(): string {
    return this.source ?? this.content.toString()
  }
}
