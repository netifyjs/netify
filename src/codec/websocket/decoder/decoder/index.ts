import { ByteBuf } from '../../../../buffer/index.ts'
import type { HandlerContext } from '../../../../channel/context/index.ts'
import { ByteToMessageDecoder } from '../../../decoder/index.ts'
import { CorruptedFrameError } from '../../error/index.ts'
import type { WebSocketFrame } from '../../frame/index.ts'
import { BinaryWebSocketFrame } from '../../frame/binary/index.ts'
import type { CloseWebSocketFrame } from '../../frame/close/index.ts'
import { ContinuationWebSocketFrame } from '../../frame/continuation/index.ts'
import { WebSocketOpcode } from '../../frame/opcode/index.ts'
import { PingWebSocketFrame } from '../../frame/ping/index.ts'
import { PongWebSocketFrame } from '../../frame/pong/index.ts'
import { TextWebSocketFrame } from '../../frame/text/index.ts'
import { WebSocketCloseStatus } from '../../status/index.ts'
import { WebSocketFrameValidator } from '../frame/index.ts'
import type { FrameHead } from '../head/index.ts'
import { WebSocketMask } from '../unmask/index.ts'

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
 * Direct callback receiving decoded RFC 6455 frame slices
 * @param opcode four bit frame opcode
 * @param finalFragment whether the FIN bit is set
 * @param bytes backing payload array
 * @param start first payload byte offset
 * @param length payload byte count
 * @param ascii whether every byte is already proven to be 7-bit ASCII
 */
export type WebSocketFrameReceiver = (
  opcode: number,
  finalFragment: boolean,
  bytes: Uint8Array,
  start: number,
  length: number,
  ascii: boolean,
) => void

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
   * Frame header, UTF-8 and close payload validator
   */
  private readonly validator: WebSocketFrameValidator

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
   * Header of the frame being read, reused across frames
   */
  private readonly head: FrameHead

  /**
   * Direct frame receiver bypassing wrapper allocations, or null
   */
  private receiver: WebSocketFrameReceiver | null

  /**
   * Extended length field size of the frame being read
   */
  private extendedLength: number

  /**
   * Total wire header size of the frame being read
   */
  private headerLength: number

  /**
   * Direct payload backing array for the active decoded frame, or null
   */
  private directBytes: Uint8Array | null

  /**
   * Direct payload start offset for the active decoded frame
   */
  private directStart: number

  /**
   * Direct payload byte length for the active decoded frame
   */
  private directLength: number

  /**
   * Whether the active direct frame is proven 7-bit ASCII
   */
  private directAscii: boolean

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
    this.validator = new WebSocketFrameValidator()
    this.fragmented = false
    this.fragmentCount = 0
    this.messagePayloadLength = 0
    this.failed = false
    this.closed = false
    this.textual = false
    this.head = {
      finalFragment: false,
      reserved: 0,
      opcode: 0,
      masked: false,
      shortLength: 0,
    }
    this.receiver = null
    this.extendedLength = 0
    this.headerLength = 0
    this.directBytes = null
    this.directStart = 0
    this.directLength = 0
    this.directAscii = false
  }

  /**
   * Installs a direct receiver for decoded frames, or null to emit frame objects
   * @param receiver callback receiving unmasked frame slices, or null
   */
  public attachReceiver(receiver: WebSocketFrameReceiver | null): void {
    this.receiver = receiver
  }

  /**
   * Reads one frame, giving up on the stream after any protocol error
   * @param context pipeline context for direct delivery and errors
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

    const receiver = this.receiver
    if (receiver !== null) {
      this.decodeDirect(context, input, out, receiver)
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

    return WebSocketFrameValidator.nextFrameLength(
      prefix,
      incoming,
      this.expectMaskedFrames,
      this.maxFramePayloadLength,
    )
  }

  /**
   * Decodes frames straight into the attached receiver without frame wrapper allocations
   * @param context pipeline context for error forwarding and state checks
   * @param input bytes gathered so far
   * @param out receives close frames
   * @param receiver direct frame callback
   */
  private decodeDirect(
    context: HandlerContext,
    input: ByteBuf,
    out: WebSocketFrame[],
    receiver: WebSocketFrameReceiver,
  ): void {
    for (;;) {
      let status: 'none' | 'frame' | 'close'
      try {
        status = this.readDirectFrame(input, out)
      } catch (error) {
        this.failed = true
        this.fragmentCount = 0
        this.directBytes = null
        input.skipBytes(input.readableBytes)
        throw error
      }

      if (status === 'none') {
        this.markExhausted()
        return
      }

      if (status === 'close') {
        if (input.isReadable()) input.skipBytes(input.readableBytes)
        return
      }

      const payloadBytes = this.directBytes
      const payloadStart = this.directStart
      const payloadLength = this.directLength
      const ascii = this.directAscii
      const opcode = this.head.opcode
      const finalFragment = this.head.finalFragment
      this.directBytes = null

      if (payloadBytes !== null) {
        try {
          receiver(
            opcode,
            finalFragment,
            payloadBytes,
            payloadStart,
            payloadLength,
            ascii,
          )
        } catch (error) {
          context.fireExceptionCaught(error)
        }
      }

      if (
        this.isRemoved ||
        this.isClosed(context.channel) ||
        context.channel.isReadPaused
      ) {
        return
      }
    }
  }

  /**
   * Reads and validates one frame into the direct staging fields, or pushes close to out
   * @param input bytes gathered so far
   * @param out receives close frames
   */
  private readDirectFrame(
    input: ByteBuf,
    out: WebSocketFrame[],
  ): 'none' | 'frame' | 'close' {
    const length = this.parseFrameHeader(input)
    if (length < 0) return 'none'

    const start = input.readerIndex
    const bytes = input.array
    const at = input.arrayOffset + start
    const head = this.head
    const extended = this.extendedLength
    const headerLength = this.headerLength
    const final = head.finalFragment
    const opcode = head.opcode

    let payloadBytes: Uint8Array
    let payloadStart: number
    let ascii = length === 0

    if (this.inPlace) {
      payloadBytes = bytes
      payloadStart = at + headerLength
      if (head.masked && length > 0) {
        if (opcode === WebSocketOpcode.TEXT && final && !this.textual) {
          ascii = WebSocketMask.shared.unmaskTextInPlace(
            bytes,
            at + 2 + extended,
            length,
          )
        } else {
          WebSocketMask.shared.unmaskBinaryInPlace(
            bytes,
            at + 2 + extended,
            length,
          )
        }
      }

      input.readerIndex = start + headerLength + length
    } else if (!head.masked) {
      input.readerIndex = start + headerLength
      payloadBytes = input.readBytes(length)
      payloadStart = 0
    } else {
      payloadBytes = WebSocketMask.shared.unmask(
        bytes,
        at + 2 + extended,
        length,
      )
      payloadStart = 0
      input.readerIndex = start + headerLength + length
    }

    this.advanceFragmentState(opcode, final, length)

    if (opcode === WebSocketOpcode.TEXT) {
      if (!(ascii && final && !this.textual)) {
        this.validator.checkText(
          payloadBytes.subarray(payloadStart, payloadStart + length),
          final,
          this.textual,
        )
      }

      this.textual = !final
    } else if (opcode === WebSocketOpcode.CONTINUATION) {
      if (this.textual) {
        this.validator.checkText(
          payloadBytes.subarray(payloadStart, payloadStart + length),
          final,
          this.textual,
        )
        this.textual = !final
      }
    } else if (opcode === WebSocketOpcode.CLOSE) {
      out.push(
        this.createClose(
          payloadBytes.subarray(payloadStart, payloadStart + length),
        ),
      )
      return 'close'
    }

    this.directBytes = payloadBytes
    this.directStart = payloadStart
    this.directLength = length
    this.directAscii = ascii
    return 'frame'
  }

  /**
   * Waits for the whole frame before reading anything, or returns null
   * @param input bytes gathered so far
   */
  private readFrame(input: ByteBuf): WebSocketFrame | null {
    const length = this.parseFrameHeader(input)
    if (length < 0) return null

    const start = input.readerIndex
    const bytes = input.array
    const at = input.arrayOffset + start
    const head = this.head
    const extended = this.extendedLength
    const headerLength = this.headerLength

    input.readerIndex = start + 2 + extended
    if (this.inPlace) return this.sliceFrame(head, input, length)
    if (!head.masked) {
      const payload = input.readBytes(length)
      return this.createFrame(head, ByteBuf.wrap(payload), payload, false)
    }

    const payload = WebSocketMask.shared.unmask(
      bytes,
      at + 2 + extended,
      length,
    )
    input.readerIndex = start + headerLength + length
    return this.createFrame(head, ByteBuf.wrap(payload), payload, false)
  }

  /**
   * Parses and validates the next frame header and returns its payload length, or -1
   * @param input bytes gathered so far
   */
  private parseFrameHeader(input: ByteBuf): number {
    const readable = input.readableBytes
    if (readable < 2) return -1

    const start = input.readerIndex
    const bytes = input.array
    const at = input.arrayOffset + start
    const head = this.readHead(bytes[at] ?? 0, bytes[at + 1] ?? 0)
    const reason = WebSocketFrameValidator.refusal(
      head,
      this.expectMaskedFrames,
      this.fragmented,
    )
    if (reason !== null) {
      throw new CorruptedFrameError(
        reason,
        WebSocketCloseStatus.PROTOCOL_ERROR.code,
      )
    }

    const shortLength = head.shortLength
    const extended = shortLength === 126 ? 2 : shortLength === 127 ? 8 : 0
    const headerLength = 2 + extended + (head.masked ? 4 : 0)
    if (readable < headerLength) return -1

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
      length = WebSocketFrameValidator.payloadLength(
        input,
        start + 2,
        shortLength,
        this.maxFramePayloadLength,
      )
    }

    if (
      !WebSocketFrameValidator.isControl(head.opcode) &&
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

    if (readable < headerLength + length) return -1

    this.extendedLength = extended
    this.headerLength = headerLength
    return length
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
      if (length > 0) {
        if (
          head.opcode === WebSocketOpcode.TEXT &&
          head.finalFragment &&
          !this.textual
        ) {
          ascii = WebSocketMask.shared.unmaskTextInPlace(
            input.array,
            input.arrayOffset + input.readerIndex,
            length,
          )
        } else {
          WebSocketMask.shared.unmaskBinaryInPlace(
            input.array,
            input.arrayOffset + input.readerIndex,
            length,
          )
        }
      }

      input.skipBytes(4)
    }

    return this.createFrame(head, input.readSlice(length), null, ascii)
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
   * Updates fragmentation counters for non-control frames
   * @param opcode four bit frame opcode
   * @param final whether the FIN bit is set
   * @param length payload byte count
   */
  private advanceFragmentState(
    opcode: number,
    final: boolean,
    length: number,
  ): void {
    if (WebSocketFrameValidator.isControl(opcode)) return

    this.fragmented = !final
    this.messagePayloadLength = final ? 0 : this.messagePayloadLength + length
    if (final) {
      this.fragmentCount = 0
    } else if (opcode === WebSocketOpcode.CONTINUATION) {
      this.fragmentCount += 1
    } else {
      this.fragmentCount = 1
    }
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
    this.advanceFragmentState(head.opcode, final, content.readableBytes)

    switch (head.opcode) {
      case WebSocketOpcode.TEXT:
        if (!(ascii && final && !this.textual)) {
          this.validator.checkText(
            bytes ?? content.toUint8Array(),
            final,
            this.textual,
          )
        }

        this.textual = !final
        return new TextWebSocketFrame(content, final)
      case WebSocketOpcode.BINARY:
        return new BinaryWebSocketFrame(content, final)
      case WebSocketOpcode.CONTINUATION:
        if (this.textual) {
          this.validator.checkText(
            bytes ?? content.toUint8Array(),
            final,
            this.textual,
          )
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
   * Reads the peer's close
   * @param payload raw close payload
   */
  private createClose(payload: Uint8Array): CloseWebSocketFrame {
    const frame = WebSocketFrameValidator.parseClose(payload)

    this.closed = true
    return frame
  }
}
