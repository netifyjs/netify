import { Buffer } from 'node:buffer'

import { ByteBuf } from '../../../buffer/bytes/index.ts'
import { WebSocketOpcode } from '../../../codec/websocket/frame/opcode/index.ts'
import { WebSocketFrameHeader } from '../../../codec/websocket/header/index.ts'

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
    return WebSocketFrameHeader.shared.size(payloadBytes) + payloadBytes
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
    const headerLength = WebSocketFrameHeader.shared.write(
      target,
      offset,
      true,
      WebSocketOpcode.BINARY,
      false,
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
    const headerLength = WebSocketFrameHeader.shared.write(
      target,
      offset,
      true,
      WebSocketOpcode.TEXT,
      false,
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
    const frame = Buffer.allocUnsafe(this.frameSize(payloadBytes))
    this.writeBinaryInto(frame, 0, bytes)
    return frame
  }

  /**
   * Encodes a single unmasked UTF-8 text frame
   * @param text UTF-8 payload
   * @param payloadBytes precomputed UTF-8 byte length
   */
  public encodeText(text: string, payloadBytes: number): Uint8Array {
    const frame = Buffer.allocUnsafe(this.frameSize(payloadBytes))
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
}
