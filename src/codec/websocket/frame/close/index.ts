import { ByteBuf } from '../../../../buffer/index.ts'
import { WebSocketCloseStatus } from '../../status/index.ts'
import { WebSocketFrame } from '../base/index.ts'
import { WebSocketOpcode } from '../opcode/index.ts'

/**
 * Close frame, optionally carrying a status code and reason
 * @class
 */
export class CloseWebSocketFrame extends WebSocketFrame {
  /**
   * Close code, or null when the peer sent none
   */
  public readonly statusCode: number | null

  /**
   * UTF-8 reason, empty if there isn't one
   */
  public readonly reasonText: string

  /**
   * Builds a close frame, checking the code and reason first
   * @param statusCode null for an empty close
   * @param reasonText up to 123 bytes once encoded
   */
  public constructor(statusCode: number | null = null, reasonText = '') {
    super(CloseWebSocketFrame.payloadOf(statusCode, reasonText), true)

    this.statusCode = statusCode
    this.reasonText = reasonText
  }

  /**
   * Two byte code followed by the reason, or nothing at all
   * @param statusCode close code, or null
   * @param reasonText reason text
   */
  private static payloadOf(
    statusCode: number | null,
    reasonText: string,
  ): ByteBuf {
    const reason = CloseWebSocketFrame.refusal(statusCode, reasonText)
    if (reason !== null) throw new RangeError(reason)

    const payload = ByteBuf.allocate(0)
    if (statusCode === null) return payload
    payload.writeUint16(statusCode)
    payload.writeString(reasonText)
    return payload
  }

  /**
   * A reason needs a code, codes have to be sendable and reasons fit in 123 bytes
   * @param statusCode close code, or null
   * @param reasonText reason text
   */
  private static refusal(
    statusCode: number | null,
    reasonText: string,
  ): string | null {
    if (statusCode === null) {
      return reasonText === '' ? null : 'Close reason needs a status'
    }

    if (!WebSocketCloseStatus.isValid(statusCode)) {
      return 'Close status is invalid'
    }

    if (new TextEncoder().encode(reasonText).length > 123) {
      return 'Close reason is too long'
    }

    return null
  }

  /**
   * Always 0x8
   */
  public get opcode(): number {
    return WebSocketOpcode.CLOSE
  }
}
