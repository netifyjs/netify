import { ByteBuf } from '../../../buffer/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'
import { MessageToByteEncoder } from '../../encoder/index.ts'
import { EncoderError } from '../../error/index.ts'
import { WebSocketFrame } from '../frame/base/index.ts'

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
   * Whether the host stores 32 bit words little endian
   */
  private static readonly littleEndian: boolean =
    new Uint8Array(Uint32Array.of(1).buffer)[0] === 1

  /**
   * Pool of random bytes for mask keys
   */
  private static readonly entropy: Uint8Array<ArrayBuffer> = new Uint8Array(
    4096,
  )

  /**
   * Offset of the next fresh byte, past the end to start with
   */
  private static cursor = 4096

  /**
   * XORs the payload with the four byte mask key, which also undoes it
   * @param bytes changed in place
   * @param key four byte mask key
   */
  public static mask(bytes: Uint8Array, key: Uint8Array): Uint8Array {
    WebSocketFrameEncoder.xor(bytes, bytes, 0, key, 0)

    return bytes
  }

  /**
   * Masks while copying, 32 bits at a time for larger payloads
   * @param source payload to read from
   * @param target buffer to write into
   * @param offset first byte to write in the target
   * @param key any array with the four key bytes in it
   * @param start position of the key within that array
   * @param from first payload byte in the source
   * @param length payload bytes to mask
   */
  private static xor(
    source: Uint8Array,
    target: Uint8Array,
    offset: number,
    key: Uint8Array,
    start: number,
    from = 0,
    length: number = source.length,
  ): void {
    const first = key[start] ?? 0
    const second = key[start + 1] ?? 0
    const third = key[start + 2] ?? 0
    const fourth = key[start + 3] ?? 0
    const whole = length - (length & 3)

    if (length >= 256) {
      const absSrc = source.byteOffset + from
      const absDst = target.byteOffset + offset
      if ((absSrc & 3) === (absDst & 3)) {
        const head = (4 - (absDst & 3)) & 3
        for (let index = 0; index < head; index++) {
          const part = index === 0 ? first : index === 1 ? second : third
          target[offset + index] = (source[from + index] ?? 0) ^ part
        }

        const r0 =
          head === 0 ? first : head === 1 ? second : head === 2 ? third : fourth
        const r1 =
          head === 0 ? second : head === 1 ? third : head === 2 ? fourth : first
        const r2 =
          head === 0 ? third : head === 1 ? fourth : head === 2 ? first : second
        const r3 =
          head === 0 ? fourth : head === 1 ? first : head === 2 ? second : third
        const word = WebSocketFrameEncoder.littleEndian
          ? (r0 | (r1 << 8) | (r2 << 16) | (r3 << 24)) >>> 0
          : ((r0 << 24) | (r1 << 16) | (r2 << 8) | r3) >>> 0
        const words = (length - head) >>> 2
        const dst = new Uint32Array(target.buffer, absDst + head, words)
        if (source === target && from === offset) {
          for (let index = 0; index < words; index++) {
            dst[index] = (dst[index] ?? 0) ^ word
          }
        } else {
          const src = new Uint32Array(source.buffer, absSrc + head, words)
          for (let index = 0; index < words; index++) {
            dst[index] = (src[index] ?? 0) ^ word
          }
        }

        for (let index = head + (words << 2); index < length; index++) {
          const byte = index & 3
          const part =
            byte === 0
              ? first
              : byte === 1
                ? second
                : byte === 2
                  ? third
                  : fourth
          target[offset + index] = (source[from + index] ?? 0) ^ part
        }

        return
      }

      const word =
        (first | (second << 8) | (third << 16) | (fourth << 24)) >>> 0
      const src = new DataView(source.buffer, absSrc, length)
      const dst = new DataView(target.buffer, absDst, length)
      for (let index = 0; index < whole; index += 4) {
        dst.setUint32(index, src.getUint32(index, true) ^ word, true)
      }

      for (let index = whole; index < length; index++) {
        const byte = index & 3
        const part =
          byte === 0 ? first : byte === 1 ? second : byte === 2 ? third : fourth
        target[offset + index] = (source[from + index] ?? 0) ^ part
      }

      return
    }

    let index = 0
    for (; index < whole; index += 4) {
      target[offset + index] = (source[from + index] ?? 0) ^ first
      target[offset + index + 1] = (source[from + index + 1] ?? 0) ^ second
      target[offset + index + 2] = (source[from + index + 2] ?? 0) ^ third
      target[offset + index + 3] = (source[from + index + 3] ?? 0) ^ fourth
    }

    for (; index < length; index++) {
      const byte = index & 3
      const part =
        byte === 0 ? first : byte === 1 ? second : byte === 2 ? third : fourth
      target[offset + index] = (source[from + index] ?? 0) ^ part
    }
  }

  /**
   * Offset of four fresh bytes in the pool
   */
  private static nextKey(): number {
    if (
      WebSocketFrameEncoder.cursor + 4 >
      WebSocketFrameEncoder.entropy.length
    ) {
      crypto.getRandomValues(WebSocketFrameEncoder.entropy)
      WebSocketFrameEncoder.cursor = 0
    }

    const start = WebSocketFrameEncoder.cursor
    WebSocketFrameEncoder.cursor += 4
    return start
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

    const start = WebSocketFrameEncoder.nextKey()
    const entropy = WebSocketFrameEncoder.entropy
    for (let index = 0; index < 4; index++) {
      target[offset + index] = entropy[start + index] ?? 0
    }

    const payloadOffset = offset + 4
    ByteBuf.writeUtf8(text, target, payloadOffset, length)
    WebSocketFrameEncoder.xor(
      target,
      target,
      payloadOffset,
      entropy,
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

    const start = WebSocketFrameEncoder.nextKey()
    const entropy = WebSocketFrameEncoder.entropy
    for (let index = 0; index < 4; index++) {
      target[offset + index] = entropy[start + index] ?? 0
    }

    WebSocketFrameEncoder.xor(
      content.array,
      target,
      offset + 4,
      entropy,
      start,
      from,
      length,
    )
  }

  /**
   * Writes the header, the mask key if any and the payload in one buffer
   * @param _context unused here
   * @param frame frame to send, control frames must be final and 125 bytes or less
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

    const start = WebSocketFrameEncoder.nextKey()
    const keyAt = 2 + extended
    for (let index = 0; index < 4; index++) {
      bytes[keyAt + index] = WebSocketFrameEncoder.entropy[start + index] ?? 0
    }

    if (text !== null) {
      ByteBuf.writeUtf8(text, bytes, header, length)
      WebSocketFrameEncoder.xor(
        bytes,
        bytes,
        header,
        WebSocketFrameEncoder.entropy,
        start,
        header,
        length,
      )
    } else if (payload !== null) {
      WebSocketFrameEncoder.xor(
        payload,
        bytes,
        header,
        WebSocketFrameEncoder.entropy,
        start,
      )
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
   * @param extended extended length width, 0, 2 or 8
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
