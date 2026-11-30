import { WebSocketFrame, type FrameSource } from '../base/index.ts'
import { WebSocketOpcode } from '../opcode/index.ts'

/**
 * Any fragment after the first in a split message
 * @class
 */
export class ContinuationWebSocketFrame extends WebSocketFrame {
  /**
   * Builds a continuation, the last one unless told otherwise
   * @param content next piece of the message
   * @param finalFragment true on the final piece
   */
  public constructor(content: FrameSource = '', finalFragment = true) {
    super(content, finalFragment)
  }

  /**
   * Always 0x0
   */
  public get opcode(): number {
    return WebSocketOpcode.CONTINUATION
  }

  /**
   * Decodes the payload as UTF-8, for fragments of a text message
   */
  public text(): string {
    return this.content.toString()
  }
}
