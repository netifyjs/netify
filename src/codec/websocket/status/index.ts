/**
 * A close code with a short reason to go with it
 * @class
 */
export class WebSocketCloseStatus {
  /**
   * 1000, all done
   */
  public static readonly NORMAL_CLOSURE: WebSocketCloseStatus =
    new WebSocketCloseStatus(1000, 'Bye')

  /**
   * 1001, the server is shutting down or the page is leaving
   */
  public static readonly GOING_AWAY: WebSocketCloseStatus =
    new WebSocketCloseStatus(1001, 'Endpoint is going away')

  /**
   * 1002, the peer broke the protocol
   */
  public static readonly PROTOCOL_ERROR: WebSocketCloseStatus =
    new WebSocketCloseStatus(1002, 'Protocol error')

  /**
   * 1003, got a kind of data that can't be taken
   */
  public static readonly UNSUPPORTED_DATA: WebSocketCloseStatus =
    new WebSocketCloseStatus(1003, 'Data is unsupported')

  /**
   * 1007, payload didn't match its type, like bad UTF-8
   */
  public static readonly INVALID_PAYLOAD: WebSocketCloseStatus =
    new WebSocketCloseStatus(1007, 'Payload is invalid')

  /**
   * 1008, generic refusal on policy grounds
   */
  public static readonly POLICY_VIOLATION: WebSocketCloseStatus =
    new WebSocketCloseStatus(1008, 'Policy is violated')

  /**
   * 1009, message over the size limit
   */
  public static readonly MESSAGE_TOO_BIG: WebSocketCloseStatus =
    new WebSocketCloseStatus(1009, 'Message is too big')

  /**
   * 1010, the server didn't agree to an extension the client needs
   */
  public static readonly MANDATORY_EXTENSION: WebSocketCloseStatus =
    new WebSocketCloseStatus(1010, 'Extension is required')

  /**
   * 1011, something broke on this side
   */
  public static readonly INTERNAL_ERROR: WebSocketCloseStatus =
    new WebSocketCloseStatus(1011, 'Internal error')

  /**
   * Numeric close code
   */
  public readonly code: number

  /**
   * Default reason text sent with the code
   */
  public readonly reasonText: string

  /**
   * Builds a status, throwing if the code can't go in a close frame
   * @param code a sendable close code
   * @param reasonText short reason to send
   */
  public constructor(code: number, reasonText: string) {
    if (!WebSocketCloseStatus.isValid(code)) {
      throw new RangeError('Close status is invalid')
    }

    this.code = code
    this.reasonText = reasonText
  }

  /**
   * 1000 to 1003, 1007 to 1014 and 3000 to 4999 can go on the wire
   * @param code close code to check
   */
  public static isValid(code: number): boolean {
    if (!Number.isInteger(code)) return false

    return (
      (code >= 1000 && code <= 1003) ||
      (code >= 1007 && code <= 1014) ||
      (code >= 3000 && code <= 4999)
    )
  }
}
