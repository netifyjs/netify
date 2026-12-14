import { ByteBuf } from '../../../../buffer/index.ts'
import type { HandlerContext } from '../../../../channel/context/index.ts'
import { MessageToByteEncoder } from '../../../encoder/index.ts'
import { EncoderError } from '../../../error/index.ts'
import { WebSocketFrame } from '../../frame/base/index.ts'
import { WebSocketMasker } from '../mask/index.ts'
import type { WebSocketEncoderOptions } from '../options/index.ts'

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
    const extended = length < 126 ? 0 : 2
    const mask = this.maskPayload ? 0x80 : 0

    target[offset] = (message.finalFragment ? 0x80 : 0) | message.opcode
    if (extended === 0) {
      target[offset + 1] = mask | length
    } else {
      target[offset + 1] = mask | 126
      target[offset + 2] = length >>> 8
      target[offset + 3] = length & 0xff
    }

    if (text !== null) {
      this.stageText(text, target, offset + 2 + extended, length)
    } else {
      this.stagePayload(message.content, target, offset + 2 + extended, length)
    }

    return 2 + extended + (this.maskPayload ? 4 : 0) + length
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

      const extended = length < 126 ? 0 : length <= 0xffff ? 2 : 8
      const headerLength = 2 + extended
      const channel = context.channel
      const offset = channel.reserve(headerLength)
      if (offset >= 0) {
        WebSocketFrameEncoder.writeHeader(
          channel.stagingBuffer,
          offset,
          message.finalFragment,
          message.opcode,
          false,
          length,
          extended,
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

    const extended = length < 126 ? 0 : length <= 0xffff ? 2 : 8
    const header = 2 + extended + (this.maskPayload ? 4 : 0)
    const bytes = new Uint8Array(header + length)

    WebSocketFrameEncoder.writeHeader(
      bytes,
      0,
      frame.finalFragment,
      frame.opcode,
      this.maskPayload,
      length,
      extended,
    )

    if (!this.maskPayload) {
      if (text !== null) ByteBuf.writeUtf8(text, bytes, header, length)
      else if (payload !== null) bytes.set(payload, header)
      return ByteBuf.wrap(bytes)
    }

    const start = WebSocketMasker.shared.writeKey(bytes, 2 + extended)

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

  /**
   * Writes the 2, 4 or 10 byte RFC 6455 frame header into target
   * @param target buffer receiving the header
   * @param offset first header byte in target
   * @param finalFragment FIN bit
   * @param opcode four-bit opcode
   * @param masked MASK bit
   * @param length payload byte count
   * @param extended extended length width
   */
  private static writeHeader(
    target: Uint8Array,
    offset: number,
    finalFragment: boolean,
    opcode: number,
    masked: boolean,
    length: number,
    extended: 0 | 2 | 8,
  ): void {
    const mask = masked ? 0x80 : 0
    target[offset] = (finalFragment ? 0x80 : 0) | opcode
    if (extended === 0) {
      target[offset + 1] = mask | length
      return
    }

    if (extended === 2) {
      target[offset + 1] = mask | 126
      target[offset + 2] = length >>> 8
      target[offset + 3] = length & 0xff
      return
    }

    target[offset + 1] = mask | 127
    const high = Math.floor(length / 0x100000000)
    const low = length >>> 0
    target[offset + 2] = (high >>> 24) & 0xff
    target[offset + 3] = (high >>> 16) & 0xff
    target[offset + 4] = (high >>> 8) & 0xff
    target[offset + 5] = high & 0xff
    target[offset + 6] = (low >>> 24) & 0xff
    target[offset + 7] = (low >>> 16) & 0xff
    target[offset + 8] = (low >>> 8) & 0xff
    target[offset + 9] = low & 0xff
  }
}
