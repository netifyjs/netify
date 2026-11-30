import { WebSocketFrame, type FrameSource } from '../base/index.ts'
import { WebSocketOpcode } from '../opcode/index.ts'

/**
 * Pong, sent back for a ping or on its own as a heartbeat
 * @class
 */
export class PongWebSocketFrame extends WebSocketFrame {
  /**
   * Builds a pong, empty by default
   * @param content usually the payload of the ping it answers
   * @param finalFragment control frames can't be fragmented, leave it true
   */
  public constructor(content: FrameSource = '', finalFragment = true) {
    super(content, finalFragment)
  }

  /**
   * Always 0xA
   */
  public get opcode(): number {
    return WebSocketOpcode.PONG
  }
}
