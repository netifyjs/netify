import { WebSocketFrame, type FrameSource } from '../base/index.ts'
import { WebSocketOpcode } from '../opcode/index.ts'

/**
 * Ping, which the peer should answer with a pong carrying the same payload
 * @class
 */
export class PingWebSocketFrame extends WebSocketFrame {
  /**
   * Builds a ping, empty by default
   * @param content up to 125 bytes, echoed back in the pong
   * @param finalFragment control frames can't be fragmented, leave it true
   */
  public constructor(content: FrameSource = '', finalFragment = true) {
    super(content, finalFragment)
  }

  /**
   * Always 0x9
   */
  public get opcode(): number {
    return WebSocketOpcode.PING
  }
}
