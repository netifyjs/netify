import { WebSocketFrame, type FrameSource } from '../base/index.ts'
import { WebSocketOpcode } from '../opcode/index.ts'

/**
 * Binary message, or the first fragment of one
 * @class
 */
export class BinaryWebSocketFrame extends WebSocketFrame {
  /**
   * Builds a binary frame, unfragmented unless told otherwise
   * @param content bytes to send
   * @param finalFragment false if continuation frames follow
   */
  public constructor(content: FrameSource = '', finalFragment = true) {
    super(content, finalFragment)
  }

  /**
   * Always 0x2
   */
  public get opcode(): number {
    return WebSocketOpcode.BINARY
  }
}
