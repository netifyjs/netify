/**
 * Which control message it is
 */
export type ControlKind = 'ping' | 'pong' | 'close'

/**
 * A ping, pong or close waiting behind the data messages
 * @class
 */
export class ControlMessage {
  /**
   * Which control message it is
   */
  public readonly kind: ControlKind

  /**
   * Ping or pong payload, empty for a close
   */
  public readonly bytes: Uint8Array

  /**
   * Close status, zero otherwise
   */
  public readonly code: number

  /**
   * Close reason, empty otherwise
   */
  public readonly reason: string

  /**
   * @param kind which control message it is
   * @param bytes ping or pong payload
   * @param code close status
   * @param reason close reason
   */
  private constructor(
    kind: ControlKind,
    bytes: Uint8Array,
    code: number,
    reason: string,
  ) {
    this.kind = kind
    this.bytes = bytes
    this.code = code
    this.reason = reason
  }

  /**
   * A ping
   * @param bytes its payload, kept as it is
   */
  public static ping(bytes: Uint8Array): ControlMessage {
    return new ControlMessage('ping', bytes, 0, '')
  }

  /**
   * A pong
   * @param bytes its payload, kept as it is
   */
  public static pong(bytes: Uint8Array): ControlMessage {
    return new ControlMessage('pong', bytes, 0, '')
  }

  /**
   * A close
   * @param code status to send
   * @param reason text to send
   */
  public static close(code: number, reason: string): ControlMessage {
    return new ControlMessage('close', new Uint8Array(0), code, reason)
  }

  /**
   * Bytes it counts for in the queue
   */
  public get size(): number {
    return this.kind === 'close'
      ? Buffer.byteLength(this.reason, 'utf8')
      : this.bytes.length
  }
}
