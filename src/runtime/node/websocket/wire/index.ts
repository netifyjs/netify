import { ByteBuf } from '../../../../buffer/bytes/index.ts'
import { WebSocketOpcode } from '../../../../codec/websocket/frame/opcode/index.ts'

/**
 * Encodes unmasked RFC 6455 server frames directly into owned byte arrays
 * @class
 */
export class NodeWebSocketWire {
  /**
   * Shared stateless wire encoder instance
   */
  public static readonly shared: NodeWebSocketWire = new NodeWebSocketWire()

  /**
   * Sets up the frame wire encoder
   */
  public constructor() {
    return
  }

  /**
   * Total wire byte count for a given payload length
   * @param payloadBytes payload length in bytes
   */
  public frameSize(payloadBytes: number): number {
    return this.headerLength(payloadBytes) + payloadBytes
  }

  /**
   * Writes an unmasked binary frame into a pre-allocated buffer
   * @param target destination buffer
   * @param offset starting byte index in target
   * @param bytes payload bytes
   */
  public writeBinaryInto(
    target: Uint8Array,
    offset: number,
    bytes: Uint8Array,
  ): void {
    const payloadBytes = bytes.byteLength
    const headerLength = this.writeHeaderAt(
      target,
      offset,
      WebSocketOpcode.BINARY,
      payloadBytes,
    )
    if (payloadBytes > 0) target.set(bytes, offset + headerLength)
  }

  /**
   * Writes an unmasked UTF-8 text frame into a pre-allocated buffer
   * @param target destination buffer
   * @param offset starting byte index in target
   * @param text UTF-8 payload
   * @param payloadBytes precomputed UTF-8 byte length
   */
  public writeTextInto(
    target: Uint8Array,
    offset: number,
    text: string,
    payloadBytes: number,
  ): void {
    const headerLength = this.writeHeaderAt(
      target,
      offset,
      WebSocketOpcode.TEXT,
      payloadBytes,
    )
    if (payloadBytes > 0) {
      ByteBuf.writeUtf8(text, target, offset + headerLength, payloadBytes)
    }
  }

  /**
   * Encodes a single unmasked binary frame
   * @param bytes payload bytes
   */
  public encodeBinary(bytes: Uint8Array): Uint8Array {
    const payloadBytes = bytes.byteLength
    const frame = new Uint8Array(this.frameSize(payloadBytes))
    this.writeBinaryInto(frame, 0, bytes)
    return frame
  }

  /**
   * Encodes a single unmasked UTF-8 text frame
   * @param text UTF-8 payload
   * @param payloadBytes precomputed UTF-8 byte length
   */
  public encodeText(text: string, payloadBytes: number): Uint8Array {
    const frame = new Uint8Array(this.frameSize(payloadBytes))
    this.writeTextInto(frame, 0, text, payloadBytes)
    return frame
  }

  /**
   * Encodes a text or binary message into one unmasked frame
   * @param message payload to frame
   * @param payloadBytes precomputed payload byte length
   */
  public encode(
    message: Uint8Array | string,
    payloadBytes: number,
  ): Uint8Array {
    if (typeof message === 'string') {
      return this.encodeText(message, payloadBytes)
    }

    return this.encodeBinary(message)
  }

  /**
   * Wire header byte count for a given payload length
   * @param payloadBytes payload length in bytes
   */
  private headerLength(payloadBytes: number): number {
    return payloadBytes < 126 ? 2 : payloadBytes <= 0xffff ? 4 : 10
  }

  /**
   * Writes an unmasked FIN frame header at an offset and returns the header size
   * @param frame target buffer
   * @param offset starting byte index in frame
   * @param opcode RFC 6455 opcode
   * @param payloadBytes payload length in bytes
   */
  private writeHeaderAt(
    frame: Uint8Array,
    offset: number,
    opcode: number,
    payloadBytes: number,
  ): number {
    frame[offset] = 0x80 | opcode
    if (payloadBytes < 126) {
      frame[offset + 1] = payloadBytes
      return 2
    }

    if (payloadBytes <= 0xffff) {
      frame[offset + 1] = 126
      frame[offset + 2] = payloadBytes >>> 8
      frame[offset + 3] = payloadBytes & 0xff
      return 4
    }

    frame[offset + 1] = 127
    const high = Math.floor(payloadBytes / 0x100000000)
    const low = payloadBytes >>> 0
    frame[offset + 2] = (high >>> 24) & 0xff
    frame[offset + 3] = (high >>> 16) & 0xff
    frame[offset + 4] = (high >>> 8) & 0xff
    frame[offset + 5] = high & 0xff
    frame[offset + 6] = (low >>> 24) & 0xff
    frame[offset + 7] = (low >>> 16) & 0xff
    frame[offset + 8] = (low >>> 8) & 0xff
    frame[offset + 9] = low & 0xff
    return 10
  }
}
