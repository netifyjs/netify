import { Buffer } from 'node:buffer'

import { ByteBuf } from '../../../../buffer/index.ts'
import type { HandlerContext } from '../../../../channel/context/index.ts'
import { MessageToByteEncoder } from '../../../encoder/index.ts'
import { EncoderError } from '../../../../error/index.ts'
import { WebSocketFrame } from '../../frame/index.ts'
import { WebSocketFrameHeader } from '../../header/index.ts'
import { WebSocketMasker } from '../mask/index.ts'

/**
 * Settings for WebSocketFrameEncoder
 */
export type WebSocketEncoderOptions = {
  /**
   * True on clients, which have to mask every frame
   */
  readonly maskPayload: boolean
}

/**
 * Writes WebSocket frames out in RFC 6455 format
 * @class
 */
export class WebSocketFrameEncoder extends MessageToByteEncoder<WebSocketFrame> {
  /**
   * Whether each frame gets a random mask key
   */
  private readonly maskPayload: boolean

  /**
   * Payload byte length computed by measure for the pending encodeInto call
   */
  private measuredLength: number

  /**
   * Sets up an encoder for one side of the connection
   * @param options whether to mask
   */
  public constructor(options: WebSocketEncoderOptions) {
    super()

    this.maskPayload = options.maskPayload
    this.measuredLength = -1
  }

  /**
   * XORs the payload with the four byte mask key, which also undoes it
   * @param bytes changed in place
   * @param key four byte mask key
   */
  public static mask(bytes: Uint8Array, key: Uint8Array): Uint8Array {
    return WebSocketMasker.shared.mask(bytes, key)
  }

  /**
   * Takes any WebSocketFrame
   * @param message the outbound message
   */
  protected accepts(message: unknown): message is WebSocketFrame {
    return message instanceof WebSocketFrame
  }

  /**
   * Bytes a small frame takes in place, or -1 for a large or invalid one
   * @param message frame going out
   */
  protected override measure(message: WebSocketFrame): number {
    const text = message.rawText
    let length: number
    if (text !== null) {
      const cached = message.textByteLength
      length = cached >= 0 ? cached : Buffer.byteLength(text, 'utf8')
    } else {
      length = message.content.readableBytes
    }

    this.measuredLength = length
    if (length > 0xffff) return -1
    if (message.opcode >= 0x8 && (length > 125 || !message.finalFragment)) {
      return -1
    }

    return 2 + (length < 126 ? 0 : 2) + (this.maskPayload ? 4 : 0) + length
  }

  /**
   * Writes the header and payload of a measured frame in place
   * @param message frame going out
   * @param target the outbound slab
   * @param offset where the frame starts
   */
  protected override encodeInto(
    message: WebSocketFrame,
    target: Uint8Array,
    offset: number,
  ): number {
    const text = message.rawText
    const length =
      text !== null ? this.measuredLength : message.content.readableBytes
    this.measuredLength = -1
    const plain = WebSocketFrameHeader.shared.write(
      target,
      offset,
      message.finalFragment,
      message.opcode,
      this.maskPayload,
      length,
    )
    if (text !== null) {
      this.stageText(text, target, offset + plain, length)
    } else {
      this.stagePayload(message.content, target, offset + plain, length)
    }

    return plain + (this.maskPayload ? 4 : 0) + length
  }

  /**
   * Stages the header for large unmasked binary frames and forwards their payload untouched
   * @param context where bytes go
   * @param message frame going out
   */
  protected override encodeTo(
    context: HandlerContext,
    message: WebSocketFrame,
  ): void {
    const measured = this.measuredLength
    this.measuredLength = -1

    if (
      !this.maskPayload &&
      message.rawText === null &&
      context.writesToSocket
    ) {
      const content = message.content
      const length = content.readableBytes
      if (message.isControl && (length > 125 || !message.finalFragment)) {
        throw new EncoderError('Control frame is invalid')
      }

      const channel = context.channel
      const offset = channel.reserve(WebSocketFrameHeader.shared.size(length))
      if (offset >= 0) {
        WebSocketFrameHeader.shared.write(
          channel.stagingBuffer,
          offset,
          message.finalFragment,
          message.opcode,
          false,
          length,
        )
        channel.commit()
        if (length > 0) context.write(content)
        return
      }
    }

    context.write(this.encodeFrame(message, measured))
  }

  /**
   * Encodes a string payload straight into the target buffer, masking in place if needed
   * @param text string payload
   * @param target the outbound buffer
   * @param offset where the key or payload goes
   * @param length UTF-8 byte length of text
   */
  private stageText(
    text: string,
    target: Uint8Array,
    offset: number,
    length: number,
  ): void {
    if (!this.maskPayload) {
      ByteBuf.writeUtf8(text, target, offset, length)
      return
    }

    const start = WebSocketMasker.shared.writeKey(target, offset)
    const payloadOffset = offset + 4
    ByteBuf.writeUtf8(text, target, payloadOffset, length)
    WebSocketMasker.shared.xorPooled(
      target,
      target,
      payloadOffset,
      start,
      payloadOffset,
      length,
    )
  }

  /**
   * Copies the payload in
   * @param content the frame's payload
   * @param target the outbound buffer
   * @param offset where the key or payload goes
   * @param length payload bytes
   */
  private stagePayload(
    content: ByteBuf,
    target: Uint8Array,
    offset: number,
    length: number,
  ): void {
    const from = content.arrayOffset + content.readerIndex
    if (!this.maskPayload) {
      ByteBuf.copyBytes(content.array, from, target, offset, length)
      return
    }

    const start = WebSocketMasker.shared.writeKey(target, offset)
    WebSocketMasker.shared.xorPooled(
      content.array,
      target,
      offset + 4,
      start,
      from,
      length,
    )
  }

  /**
   * Writes the header, the mask key if any and the payload in one buffer
   * @param _context unused here
   * @param frame frame to send
   */
  protected encode(_context: HandlerContext, frame: WebSocketFrame): ByteBuf {
    return this.encodeFrame(frame, -1)
  }

  /**
   * Encodes a frame into a single ByteBuf, reusing a pre-measured text byte length
   * @param frame frame to send
   * @param measured pre-computed UTF-8 byte length, or -1
   */
  private encodeFrame(frame: WebSocketFrame, measured: number): ByteBuf {
    const text = frame.rawText
    const payload = text === null ? frame.content.toUint8Array() : null
    const length =
      text !== null
        ? measured >= 0
          ? measured
          : frame.textByteLength >= 0
            ? frame.textByteLength
            : Buffer.byteLength(text, 'utf8')
        : (payload?.length ?? 0)
    if (frame.isControl && (length > 125 || !frame.finalFragment)) {
      throw new EncoderError('Control frame is invalid')
    }

    const plain = WebSocketFrameHeader.shared.size(length)
    const header = plain + (this.maskPayload ? 4 : 0)
    const bytes = Buffer.allocUnsafe(header + length)

    WebSocketFrameHeader.shared.write(
      bytes,
      0,
      frame.finalFragment,
      frame.opcode,
      this.maskPayload,
      length,
    )

    if (!this.maskPayload) {
      if (text !== null) ByteBuf.writeUtf8(text, bytes, header, length)
      else if (payload !== null) bytes.set(payload, header)
      return ByteBuf.wrap(bytes)
    }

    const start = WebSocketMasker.shared.writeKey(bytes, plain)

    if (text !== null) {
      ByteBuf.writeUtf8(text, bytes, header, length)
      WebSocketMasker.shared.xorPooled(
        bytes,
        bytes,
        header,
        start,
        header,
        length,
      )
    } else if (payload !== null) {
      WebSocketMasker.shared.xorPooled(payload, bytes, header, start)
    }

    return ByteBuf.wrap(bytes)
  }
}
