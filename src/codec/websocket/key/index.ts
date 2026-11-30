/**
 * The Sec-WebSocket-Key sent in the handshake
 * @class
 */
export class WebSocketKey {
  /**
   * Fixed GUID from RFC 6455 used to work out the accept value
   */
  public static readonly GUID: string = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11'

  /**
   * Base64 key as sent in the header
   */
  public readonly value: string

  /**
   * Wraps a key from the peer, or makes a random one
   * @param value leave it out for a fresh random key
   */
  public constructor(
    value: string = crypto.getRandomValues(new Uint8Array(16)).toBase64(),
  ) {
    this.value = value
  }

  /**
   * True if it looks like 16 bytes of base64
   */
  public get isValid(): boolean {
    return /^[A-Za-z0-9+/]{21}[AQgw]==$/.test(this.value)
  }

  /**
   * Base64 SHA-1 of the key plus the GUID, for Sec-WebSocket-Accept
   */
  public accept(): string {
    return new Bun.CryptoHasher('sha1')
      .update(`${this.value}${WebSocketKey.GUID}`)
      .digest('base64')
  }
}
