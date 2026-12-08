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
   * Sets up an encoder for one side of the connection
   * @param options whether to mask
   */
  public constructor(options: WebSocketEncoderOptions) {
    super()

    this.maskPayload = options.maskPayload
  }

  /**
   * Pool of random bytes for mask keys
   */
  private static readonly entropy: Uint8Array = new Uint8Array(4096)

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
   * Masks while copying, four bytes at a time with a tail loop for the rest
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
    const length = message.content.readableBytes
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
    const content = message.content
    const length = content.readableBytes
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

    this.stagePayload(content, target, offset + 2 + extended, length)
    return 2 + extended + (this.maskPayload ? 4 : 0) + length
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
   * @param context unused here
   * @param frame frame to send, control frames must be final and 125 bytes or less
   */
  protected encode(context: HandlerContext, frame: WebSocketFrame): ByteBuf {
    const payload = frame.content.toUint8Array()
    const length = payload.length
    if (frame.isControl && (length > 125 || !frame.finalFragment)) {
      throw new EncoderError('Control frame is invalid')
    }

    const extended = length < 126 ? 0 : length <= 0xffff ? 2 : 8
    const header = 2 + extended + (this.maskPayload ? 4 : 0)
    const bytes = new Uint8Array(header + length)

    bytes[0] = (frame.finalFragment ? 0x80 : 0) | frame.opcode
    const mask = this.maskPayload ? 0x80 : 0
    if (extended === 0) {
      bytes[1] = mask | length
    } else if (extended === 2) {
      bytes[1] = mask | 126
      bytes[2] = length >>> 8
      bytes[3] = length & 0xff
    } else {
      bytes[1] = mask | 127
      new DataView(bytes.buffer).setBigUint64(2, BigInt(length))
    }

    if (!this.maskPayload) {
      bytes.set(payload, header)
      return ByteBuf.wrap(bytes)
    }

    const start = WebSocketFrameEncoder.nextKey()
    const keyAt = 2 + extended
    for (let index = 0; index < 4; index++) {
      bytes[keyAt + index] = WebSocketFrameEncoder.entropy[start + index] ?? 0
    }

    WebSocketFrameEncoder.xor(
      payload,
      bytes,
      header,
      WebSocketFrameEncoder.entropy,
      start,
    )
    return ByteBuf.wrap(bytes)
  }
}
