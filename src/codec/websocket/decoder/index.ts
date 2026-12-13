import { isUtf8 } from 'node:buffer'

import { ByteBuf } from '../../../buffer/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'
import { ByteToMessageDecoder } from '../../decoder/index.ts'
import { CorruptedFrameError } from '../error/index.ts'
import type { WebSocketFrame } from '../frame/base/index.ts'
import { BinaryWebSocketFrame } from '../frame/binary/index.ts'
import { CloseWebSocketFrame } from '../frame/close/index.ts'
import { ContinuationWebSocketFrame } from '../frame/continuation/index.ts'
import { WebSocketOpcode } from '../frame/opcode/index.ts'
import { PingWebSocketFrame } from '../frame/ping/index.ts'
import { PongWebSocketFrame } from '../frame/pong/index.ts'
import { TextWebSocketFrame } from '../frame/text/index.ts'
import { WebSocketCloseStatus } from '../status/index.ts'

/**
 * Settings for WebSocketFrameDecoder
 */
export type WebSocketDecoderOptions = {
  /**
   * True on servers, since clients have to mask every frame
   */
  readonly expectMaskedFrames: boolean

  /**
   * Payloads over this many bytes close with 1009, 64 KiB by default
   */
  readonly maxFramePayloadLength?: number

  /**
   * Cumulative bytes allowed across fragmented messages, 16x frame cap by default
   */
  readonly maxMessagePayloadLength?: number

  /**
   * Maximum fragments in one message, 1024 by default, 0 for unlimited
   */
  readonly maxFragments?: number

  /**
   * Unmask and slice frames in the read buffer, on by default
   */
  readonly inPlace?: boolean
}

/**
 * Fields packed into the first two header bytes
 */
type FrameHead = {
  /**
   * The FIN bit
   */
  finalFragment: boolean

  /**
   * RSV1 to RSV3, which have to be zero without extensions
   */
  reserved: number

  /**
   * Low four bits of the first byte
   */
  opcode: number

  /**
   * The MASK bit
   */
  masked: boolean

  /**
   * Payload length, or 126 and 127 to point at a longer field
   */
  shortLength: number
}

/**
 * Reads RFC 6455 frames off the wire and unmasks them
 * @class
 */
export class WebSocketFrameDecoder extends ByteToMessageDecoder<WebSocketFrame> {
  /**
   * 64 KiB
   */
  public static readonly defaultMaxFramePayloadLength: number = 65536

  /**
   * Default cap on fragments in one message
   */
  public static readonly defaultMaxFragments: number = 1024

  /**
   * Whether the host stores 32 bit words little endian
   */
  private static readonly littleEndian: boolean =
    new Uint8Array(Uint32Array.of(1).buffer)[0] === 1

  /**
   * Throws on bad UTF-8, used for close reasons
   */
  private static readonly utf8: TextDecoder = new TextDecoder('utf-8', {
    /**
     * Throw rather than swap in replacement characters
     */
    fatal: true,
  })

  /**
   * Whether frames must be masked, refusing the other kind
   */
  private readonly expectMaskedFrames: boolean

  /**
   * Payload cap in bytes
   */
  private readonly maxFramePayloadLength: number

  /**
   * Cumulative payload cap across fragmented messages
   */
  private readonly maxMessagePayloadLength: number

  /**
   * Maximum fragments allowed in one message, 0 for unlimited
   */
  private readonly maxFragments: number

  /**
   * Whether frames are slices of the read buffer
   */
  private readonly inPlace: boolean

  /**
   * Set between the first fragment and the final one
   */
  private fragmented: boolean

  /**
   * Fragments read in the current fragmented message
   */
  private fragmentCount: number

  /**
   * Cumulative bytes read in the current fragmented message
   */
  private messagePayloadLength: number

  /**
   * Once set, every later byte is thrown away
   */
  private failed: boolean

  /**
   * Peer sent a close
   */
  private closed: boolean

  /**
   * Reading a text message
   */
  private textual: boolean

  /**
   * UTF-8 checker for fragmented text
   */
  private stream: TextDecoder | null

  /**
   * Header of the frame being read, reused so no frame allocates one
   */
  private readonly head: FrameHead

  /**
   * Sets up a decoder for one side of the connection
   * @param options masking rule and payload cap of at least 125
   */
  public constructor(options: WebSocketDecoderOptions) {
    const limit =
      options.maxFramePayloadLength ??
      WebSocketFrameDecoder.defaultMaxFramePayloadLength
    if (!Number.isSafeInteger(limit) || limit < 125) {
      throw new RangeError('Frame limit is invalid')
    }

    const messageLimit =
      options.maxMessagePayloadLength ??
      Math.min(limit * 16, Number.MAX_SAFE_INTEGER)
    if (!Number.isSafeInteger(messageLimit) || messageLimit <= 0) {
      throw new RangeError('Message limit is invalid')
    }

    const maxFragments =
      options.maxFragments ?? WebSocketFrameDecoder.defaultMaxFragments
    if (!Number.isSafeInteger(maxFragments) || maxFragments < 0) {
      throw new RangeError('Max fragments is invalid')
    }

    super(
      ByteToMessageDecoder.sized(
        {
          /**
           * WebSocket frames carry their own slices and do not use the frame pool
           */
          pooled: false,
        },
        limit + 14,
      ),
    )

    this.expectMaskedFrames = options.expectMaskedFrames
    this.maxFramePayloadLength = limit
    this.maxMessagePayloadLength = messageLimit
    this.maxFragments = maxFragments
    this.inPlace = options.inPlace ?? true
    this.fragmented = false
    this.fragmentCount = 0
    this.messagePayloadLength = 0
    this.failed = false
    this.closed = false
    this.textual = false
    this.stream = null
    this.head = {
      finalFragment: false,
      reserved: 0,
      opcode: 0,
      masked: false,
      shortLength: 0,
    }
  }

  /**
   * Reads one frame, giving up on the stream after any protocol error
   * @param context unused here
   * @param input bytes gathered so far
   * @param out where finished frames go
   */
  protected decode(
    context: HandlerContext,
    input: ByteBuf,
    out: WebSocketFrame[],
  ): void {
    if (this.failed || this.closed) {
      input.skipBytes(input.readableBytes)
      return
    }

    try {
      for (;;) {
        const frame = this.readFrame(input)
        if (frame === null) {
          this.markExhausted()
          return
        }

        out.push(frame)
        if (frame.opcode === WebSocketOpcode.CLOSE) {
          if (input.isReadable()) input.skipBytes(input.readableBytes)
          return
        }
      }
    } catch (error) {
      this.failed = true
      this.fragmentCount = 0
      input.skipBytes(input.readableBytes)
      throw error
    }
  }

  /**
   * Total byte size of the next WebSocket frame across prefix and incoming, or -1
   * @param prefix leftover bytes from earlier reads
   * @param incoming newly arrived bytes
   */
  protected override nextFrameLength(
    prefix: ByteBuf,
    incoming: ByteBuf,
  ): number {
    if (this.failed || this.closed) return -1

    const prefixLength = prefix.readableBytes
    const total = prefixLength + incoming.readableBytes
    if (total < 2) return -1

    const prefixBytes = prefix.array
    const prefixStart = prefix.arrayOffset + prefix.readerIndex
    const incomingBytes = incoming.array
    const incomingStart = incoming.arrayOffset + incoming.readerIndex

    const second = WebSocketFrameDecoder.byteAcross(
      prefixBytes,
      prefixStart,
      prefixLength,
      incomingBytes,
      incomingStart,
      1,
    )
    const masked = (second & 0x80) !== 0
    if (masked !== this.expectMaskedFrames) return -1

    const shortLength = second & 0x7f
    const extended = shortLength === 126 ? 2 : shortLength === 127 ? 8 : 0
    const headerLength = 2 + extended + (masked ? 4 : 0)
    if (total < headerLength) return -1

    let payloadLength: number
    if (shortLength < 126) {
      payloadLength = shortLength
    } else if (shortLength === 126) {
      const b2 = WebSocketFrameDecoder.byteAcross(
        prefixBytes,
        prefixStart,
        prefixLength,
        incomingBytes,
        incomingStart,
        2,
      )
      const b3 = WebSocketFrameDecoder.byteAcross(
        prefixBytes,
        prefixStart,
        prefixLength,
        incomingBytes,
        incomingStart,
        3,
      )
      payloadLength = (b2 << 8) | b3
      if (payloadLength < 126) return -1
    } else {
      const b2 = WebSocketFrameDecoder.byteAcross(
        prefixBytes,
        prefixStart,
        prefixLength,
        incomingBytes,
        incomingStart,
        2,
      )
      if ((b2 & 0x80) !== 0) return -1

      const b3 = WebSocketFrameDecoder.byteAcross(
        prefixBytes,
        prefixStart,
        prefixLength,
        incomingBytes,
        incomingStart,
        3,
      )
      const b4 = WebSocketFrameDecoder.byteAcross(
        prefixBytes,
        prefixStart,
        prefixLength,
        incomingBytes,
        incomingStart,
        4,
      )
      const b5 = WebSocketFrameDecoder.byteAcross(
        prefixBytes,
        prefixStart,
        prefixLength,
        incomingBytes,
        incomingStart,
        5,
      )
      const high = ((b2 << 24) | (b3 << 16) | (b4 << 8) | b5) >>> 0
      if (high > 0x1fffff) return -1

      const b6 = WebSocketFrameDecoder.byteAcross(
        prefixBytes,
        prefixStart,
        prefixLength,
        incomingBytes,
        incomingStart,
        6,
      )
      const b7 = WebSocketFrameDecoder.byteAcross(
        prefixBytes,
        prefixStart,
        prefixLength,
        incomingBytes,
        incomingStart,
        7,
      )
      const b8 = WebSocketFrameDecoder.byteAcross(
        prefixBytes,
        prefixStart,
        prefixLength,
        incomingBytes,
        incomingStart,
        8,
      )
      const b9 = WebSocketFrameDecoder.byteAcross(
        prefixBytes,
        prefixStart,
        prefixLength,
        incomingBytes,
        incomingStart,
        9,
      )
      const low = ((b6 << 24) | (b7 << 16) | (b8 << 8) | b9) >>> 0
      payloadLength = high * 0x100000000 + low
      if (payloadLength <= 0xffff) return -1
    }

    if (payloadLength > this.maxFramePayloadLength) return -1

    const frameLength = headerLength + payloadLength
    if (total < frameLength) return -1

    return frameLength
  }

  /**
   * Reads one byte at a logical offset spanning prefix and incoming
   * @param prefixBytes backing array for prefix
   * @param prefixStart readable start in prefixBytes
   * @param prefixLength readable bytes in prefix
   * @param incomingBytes backing array for incoming
   * @param incomingStart readable start in incomingBytes
   * @param offset logical byte offset from the start of prefix
   */
  private static byteAcross(
    prefixBytes: Uint8Array,
    prefixStart: number,
    prefixLength: number,
    incomingBytes: Uint8Array,
    incomingStart: number,
    offset: number,
  ): number {
    return offset < prefixLength
      ? (prefixBytes[prefixStart + offset] ?? 0)
      : (incomingBytes[incomingStart + (offset - prefixLength)] ?? 0)
  }

  /**
   * Waits for the whole frame before reading anything, or returns null
   * @param input bytes gathered so far
   */
  private readFrame(input: ByteBuf): WebSocketFrame | null {
    const readable = input.readableBytes
    if (readable < 2) return null

    const start = input.readerIndex
    const bytes = input.array
    const at = input.arrayOffset + start
    const head = this.readHead(bytes[at] ?? 0, bytes[at + 1] ?? 0)
    const reason = this.refusal(head)
    if (reason !== null) {
      throw new CorruptedFrameError(
        reason,
        WebSocketCloseStatus.PROTOCOL_ERROR.code,
      )
    }

    const shortLength = head.shortLength
    const extended = shortLength === 126 ? 2 : shortLength === 127 ? 8 : 0
    const headerLength = 2 + extended + (head.masked ? 4 : 0)
    if (readable < headerLength) return null

    let length: number
    if (shortLength < 126) {
      length = shortLength
      if (length > this.maxFramePayloadLength) {
        throw new CorruptedFrameError(
          'Frame is too large',
          WebSocketCloseStatus.MESSAGE_TOO_BIG.code,
        )
      }
    } else if (shortLength === 126) {
      length = ((bytes[at + 2] ?? 0) << 8) | (bytes[at + 3] ?? 0)
      if (length < 126) {
        throw new CorruptedFrameError(
          'Frame length is not minimal',
          WebSocketCloseStatus.PROTOCOL_ERROR.code,
        )
      }

      if (length > this.maxFramePayloadLength) {
        throw new CorruptedFrameError(
          'Frame is too large',
          WebSocketCloseStatus.MESSAGE_TOO_BIG.code,
        )
      }
    } else {
      length = this.payloadLength(input, start + 2, shortLength)
    }

    if (
      !WebSocketFrameDecoder.isControl(head.opcode) &&
      this.messagePayloadLength + length > this.maxMessagePayloadLength
    ) {
      throw new CorruptedFrameError(
        'Message is too large',
        WebSocketCloseStatus.MESSAGE_TOO_BIG.code,
      )
    }

    if (
      head.opcode === WebSocketOpcode.CONTINUATION &&
      this.maxFragments > 0 &&
      this.fragmentCount + 1 > this.maxFragments
    ) {
      throw new CorruptedFrameError(
        'Too many fragments',
        WebSocketCloseStatus.MESSAGE_TOO_BIG.code,
      )
    }

    if (readable < headerLength + length) return null

    input.readerIndex = start + 2 + extended
    if (this.inPlace) return this.sliceFrame(head, input, length)
    if (!head.masked) {
      const payload = input.readBytes(length)
      return this.createFrame(head, ByteBuf.wrap(payload), payload, false)
    }

    const payload = WebSocketFrameDecoder.unmask(
      bytes,
      at + 2 + extended,
      length,
    )
    input.readerIndex = start + headerLength + length
    return this.createFrame(head, ByteBuf.wrap(payload), payload, false)
  }

  /**
   * Frames a slice of the input
   * @param head unpacked header bits
   * @param input sitting at the mask key or payload
   * @param length payload bytes
   */
  private sliceFrame(
    head: FrameHead,
    input: ByteBuf,
    length: number,
  ): WebSocketFrame {
    let ascii = length === 0
    if (head.masked) {
      ascii = WebSocketFrameDecoder.unmaskInPlace(
        input.array,
        input.arrayOffset + input.readerIndex,
        length,
      )
      input.skipBytes(4)
    }

    return this.createFrame(head, input.readSlice(length), null, ascii)
  }

  /**
   * Unmasks a payload without copying it and reports whether every byte is 7-bit ASCII
   * @param bytes the input's backing bytes
   * @param keyAt where the masking key starts
   * @param length payload bytes after the key
   */
  private static unmaskInPlace(
    bytes: Uint8Array,
    keyAt: number,
    length: number,
  ): boolean {
    const first = bytes[keyAt] ?? 0
    const second = bytes[keyAt + 1] ?? 0
    const third = bytes[keyAt + 2] ?? 0
    const fourth = bytes[keyAt + 3] ?? 0
    const start = keyAt + 4
    let high = 0

    if (length >= 256) {
      const absStart = bytes.byteOffset + start
      const head = (4 - (absStart & 3)) & 3
      for (let index = 0; index < head; index++) {
        const part = index === 0 ? first : index === 1 ? second : third
        const out = (bytes[start + index] ?? 0) ^ part
        bytes[start + index] = out
        high |= out
      }

      const r0 =
        head === 0 ? first : head === 1 ? second : head === 2 ? third : fourth
      const r1 =
        head === 0 ? second : head === 1 ? third : head === 2 ? fourth : first
      const r2 =
        head === 0 ? third : head === 1 ? fourth : head === 2 ? first : second
      const r3 =
        head === 0 ? fourth : head === 1 ? first : head === 2 ? second : third
      const word = WebSocketFrameDecoder.littleEndian
        ? (r0 | (r1 << 8) | (r2 << 16) | (r3 << 24)) >>> 0
        : ((r0 << 24) | (r1 << 16) | (r2 << 8) | r3) >>> 0
      const words = (length - head) >>> 2
      const view = new Uint32Array(bytes.buffer, absStart + head, words)
      let wordHigh = 0
      for (let index = 0; index < words; index++) {
        const out = (view[index] ?? 0) ^ word
        view[index] = out
        wordHigh |= out
      }

      for (let index = head + (words << 2); index < length; index++) {
        const byte = index & 3
        const part =
          byte === 0 ? first : byte === 1 ? second : byte === 2 ? third : fourth
        const out = (bytes[start + index] ?? 0) ^ part
        bytes[start + index] = out
        high |= out
      }

      return (high & 0x80) === 0 && (wordHigh & 0x80808080) === 0
    }

    const whole = length - (length & 3)

    let index = 0
    for (; index < whole; index += 4) {
      const at = start + index
      const b0 = (bytes[at] ?? 0) ^ first
      const b1 = (bytes[at + 1] ?? 0) ^ second
      const b2 = (bytes[at + 2] ?? 0) ^ third
      const b3 = (bytes[at + 3] ?? 0) ^ fourth
      bytes[at] = b0
      bytes[at + 1] = b1
      bytes[at + 2] = b2
      bytes[at + 3] = b3
      high |= b0 | b1 | b2 | b3
    }

    for (; index < length; index++) {
      const byte = index & 3
      const part =
        byte === 0 ? first : byte === 1 ? second : byte === 2 ? third : fourth
      const out = (bytes[start + index] ?? 0) ^ part
      bytes[start + index] = out
      high |= out
    }

    return (high & 0x80) === 0
  }

  /**
   * Copies a masked payload out of the input and unmasks it in the same pass
   * @param bytes the input's backing bytes
   * @param keyAt where the masking key starts
   * @param length payload bytes after the key
   */
  private static unmask(
    bytes: Uint8Array,
    keyAt: number,
    length: number,
  ): Uint8Array {
    const first = bytes[keyAt] ?? 0
    const second = bytes[keyAt + 1] ?? 0
    const third = bytes[keyAt + 2] ?? 0
    const fourth = bytes[keyAt + 3] ?? 0
    const start = keyAt + 4
    const payload = new Uint8Array(length)
    const whole = length - (length & 3)

    if (length >= 256) {
      const absStart = bytes.byteOffset + start
      if ((absStart & 3) === 0) {
        const words = length >>> 2
        const word = WebSocketFrameDecoder.littleEndian
          ? (first | (second << 8) | (third << 16) | (fourth << 24)) >>> 0
          : ((first << 24) | (second << 16) | (third << 8) | fourth) >>> 0
        const src = new Uint32Array(bytes.buffer, absStart, words)
        const dst = new Uint32Array(payload.buffer, 0, words)
        for (let index = 0; index < words; index++) {
          dst[index] = (src[index] ?? 0) ^ word
        }
      } else {
        const word =
          (first | (second << 8) | (third << 16) | (fourth << 24)) >>> 0
        const src = new DataView(bytes.buffer, absStart, length)
        const dst = new DataView(payload.buffer, 0, length)
        for (let index = 0; index < whole; index += 4) {
          dst.setUint32(index, src.getUint32(index, true) ^ word, true)
        }
      }

      for (let index = whole; index < length; index++) {
        const byte = index & 3
        const part =
          byte === 0 ? first : byte === 1 ? second : byte === 2 ? third : fourth
        payload[index] = (bytes[start + index] ?? 0) ^ part
      }

      return payload
    }

    let index = 0
    for (; index < whole; index += 4) {
      payload[index] = (bytes[start + index] ?? 0) ^ first
      payload[index + 1] = (bytes[start + index + 1] ?? 0) ^ second
      payload[index + 2] = (bytes[start + index + 2] ?? 0) ^ third
      payload[index + 3] = (bytes[start + index + 3] ?? 0) ^ fourth
    }

    for (; index < length; index++) {
      const byte = index & 3
      const part =
        byte === 0 ? first : byte === 1 ? second : byte === 2 ? third : fourth
      payload[index] = (bytes[start + index] ?? 0) ^ part
    }

    return payload
  }

  /**
   * Unpacks the FIN, RSV, opcode, MASK and length bits
   * @param first FIN, RSV and opcode
   * @param second MASK and the short length
   */
  private readHead(first: number, second: number): FrameHead {
    const head = this.head
    head.finalFragment = (first & 0x80) !== 0
    head.reserved = first & 0x70
    head.opcode = first & 0x0f
    head.masked = (second & 0x80) !== 0
    head.shortLength = second & 0x7f

    return head
  }

  /**
   * Opcodes from 0x8 up are control frames
   * @param opcode four bit opcode
   */
  private static isControl(opcode: number): boolean {
    return opcode >= 0x8
  }

  /**
   * Catches reserved bits, wrong masking, bad opcodes and fragments out of order
   * @param head unpacked header bits
   */
  private refusal(head: FrameHead): string | null {
    const opcode = head.opcode
    const control = opcode >= 0x8

    if (head.reserved !== 0) return 'Reserved bits are set'
    if (head.masked !== this.expectMaskedFrames) {
      return head.masked ? 'Frame is masked' : 'Frame is not masked'
    }

    if (opcode > 2 && (opcode < 8 || opcode > 10)) {
      return 'Opcode is unknown'
    }

    if (control && !head.finalFragment) return 'Control frame is fragmented'
    if (control && head.shortLength > 125) return 'Control frame is too large'
    if (head.opcode === WebSocketOpcode.CONTINUATION && !this.fragmented) {
      return 'Continuation is unexpected'
    }

    if (!control && head.opcode !== 0 && this.fragmented) {
      return 'Fragment is missing'
    }

    return null
  }

  /**
   * Reads any 16 or 64 bit length, closing with 1009 if it's too big
   * @param input buffer to peek into
   * @param index where the extended length starts
   * @param shortLength 126 or 127 means read further
   */
  private payloadLength(
    input: ByteBuf,
    index: number,
    shortLength: number,
  ): number {
    if (shortLength === 126) {
      const length = input.getUint16(index)
      if (length < 126) {
        throw new CorruptedFrameError(
          'Frame length is not minimal',
          WebSocketCloseStatus.PROTOCOL_ERROR.code,
        )
      }

      if (length > this.maxFramePayloadLength) {
        throw new CorruptedFrameError(
          'Frame is too large',
          WebSocketCloseStatus.MESSAGE_TOO_BIG.code,
        )
      }

      return length
    }

    if (shortLength === 127) {
      const length = input.getUint64(index)
      if (length <= 0xffffn || (length & (1n << 63n)) !== 0n) {
        throw new CorruptedFrameError(
          'Frame length is invalid',
          WebSocketCloseStatus.PROTOCOL_ERROR.code,
        )
      }

      if (length > BigInt(this.maxFramePayloadLength)) {
        throw new CorruptedFrameError(
          'Frame is too large',
          WebSocketCloseStatus.MESSAGE_TOO_BIG.code,
        )
      }

      return Number(length)
    }

    if (shortLength > this.maxFramePayloadLength) {
      throw new CorruptedFrameError(
        'Frame is too large',
        WebSocketCloseStatus.MESSAGE_TOO_BIG.code,
      )
    }

    return shortLength
  }

  /**
   * Wraps the payload in the right frame class and updates the fragment state
   * @param head unpacked header bits
   * @param content payload, already unmasked
   * @param bytes the same payload as an array, or null
   * @param ascii true if every payload byte is already proven to be 7-bit ASCII
   */
  private createFrame(
    head: FrameHead,
    content: ByteBuf,
    bytes: Uint8Array | null,
    ascii: boolean,
  ): WebSocketFrame {
    const final = head.finalFragment

    if (!WebSocketFrameDecoder.isControl(head.opcode)) {
      this.fragmented = !final
      this.messagePayloadLength = final
        ? 0
        : this.messagePayloadLength + content.readableBytes
      if (final) {
        this.fragmentCount = 0
      } else if (head.opcode === WebSocketOpcode.CONTINUATION) {
        this.fragmentCount += 1
      } else {
        this.fragmentCount = 1
      }
    }

    switch (head.opcode) {
      case WebSocketOpcode.TEXT:
        if (!(ascii && final && !this.textual)) {
          this.checkText(bytes ?? content.toUint8Array(), final)
        }

        this.textual = !final
        return new TextWebSocketFrame(content, final)
      case WebSocketOpcode.BINARY:
        return new BinaryWebSocketFrame(content, final)
      case WebSocketOpcode.CONTINUATION:
        if (this.textual) {
          this.checkText(bytes ?? content.toUint8Array(), final)
          this.textual = !final
        }

        return new ContinuationWebSocketFrame(content, final)
      case WebSocketOpcode.PING:
        return new PingWebSocketFrame(content)
      case WebSocketOpcode.PONG:
        return new PongWebSocketFrame(content)
      default:
        return this.createClose(bytes ?? content.toUint8Array())
    }
  }

  /**
   * Rejects bad UTF-8
   * @param payload text bytes, already unmasked
   * @param final whether the message ends here
   */
  private checkText(payload: Uint8Array, final: boolean): void {
    if (final && !this.textual) {
      if (isUtf8(payload)) return

      throw new CorruptedFrameError(
        'Text is invalid',
        WebSocketCloseStatus.INVALID_PAYLOAD.code,
      )
    }

    this.stream ??= new TextDecoder('utf-8', {
      /**
       * Throw on bad bytes
       */
      fatal: true,
    })
    try {
      this.stream.decode(payload, {
        /**
         * Hold a split character
         */
        stream: !final,
      })
    } catch (cause) {
      throw new CorruptedFrameError(
        'Text is invalid',
        WebSocketCloseStatus.INVALID_PAYLOAD.code,
        { cause },
      )
    }
  }

  /**
   * Reads the peer's close
   * @param payload raw close payload
   */
  private createClose(payload: Uint8Array): CloseWebSocketFrame {
    const frame = WebSocketFrameDecoder.parseClose(payload)

    this.closed = true
    return frame
  }

  /**
   * Parses the close code and UTF-8 reason, an empty payload meaning no code
   * @param payload raw close payload
   */
  private static parseClose(payload: Uint8Array): CloseWebSocketFrame {
    if (payload.length === 0) return new CloseWebSocketFrame()

    const status = ((payload[0] ?? 0) << 8) | (payload[1] ?? 0)
    if (payload.length === 1 || !WebSocketCloseStatus.isValid(status)) {
      throw new CorruptedFrameError(
        'Close status is invalid',
        WebSocketCloseStatus.PROTOCOL_ERROR.code,
      )
    }

    let reason: string
    try {
      reason = WebSocketFrameDecoder.utf8.decode(payload.subarray(2))
    } catch (cause) {
      throw new CorruptedFrameError(
        'Close reason is invalid',
        WebSocketCloseStatus.INVALID_PAYLOAD.code,
        { cause },
      )
    }

    return new CloseWebSocketFrame(status, reason)
  }
}
