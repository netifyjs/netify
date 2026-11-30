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
