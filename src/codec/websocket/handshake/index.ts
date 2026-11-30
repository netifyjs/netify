import type { HttpHeaders } from '../../http/headers/index.ts'

/**
 * Fired as a user event once the handshake is done and frames can flow
 * @class
 */
export class WebSocketHandshakeComplete {
  /**
   * Path the handshake was made on
   */
  public readonly uri: string

  /**
   * Headers the peer sent during the handshake
   */
  public readonly headers: HttpHeaders

  /**
   * Subprotocol both sides agreed on, or null
   */
  public readonly subprotocol: string | null

  /**
   * Builds the event
   * @param uri path the handshake was made on
   * @param headers what the peer sent
   * @param subprotocol agreed subprotocol, or null
   */
  public constructor(
    uri: string,
    headers: HttpHeaders,
    subprotocol: string | null,
  ) {
    this.uri = uri
    this.headers = headers
    this.subprotocol = subprotocol
  }
}
