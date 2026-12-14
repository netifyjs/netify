import { isUtf8 } from 'node:buffer'

import type { ByteBuf } from '../../../../buffer/index.ts'
import { CorruptedFrameError } from '../../error/index.ts'
import { CloseWebSocketFrame } from '../../frame/close/index.ts'
import { WebSocketOpcode } from '../../frame/opcode/index.ts'
import { WebSocketCloseStatus } from '../../status/index.ts'
import type { FrameHead } from '../head/index.ts'

/**
 * Validates WebSocket frame headers, UTF-8 text payloads and close frames
 * @class
 */
export class WebSocketFrameValidator {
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
   * UTF-8 checker for fragmented text, or null
   */
  private stream: TextDecoder | null

  /**
   * Sets up a validator with no active fragmented UTF-8 stream
   */
  public constructor() {
    this.stream = null
  }

  /**
   * Opcodes from 0x8 up are control frames
   * @param opcode four bit opcode
   */
  public static isControl(opcode: number): boolean {
    return opcode >= 0x8
  }

  /**
   * Catches reserved bits, wrong masking, bad opcodes and fragments out of order
   * @param head unpacked header bits
   * @param expectMaskedFrames whether frames must carry a mask
   * @param fragmented whether a fragmented message is in progress
   */
  public static refusal(
    head: FrameHead,
    expectMaskedFrames: boolean,
    fragmented: boolean,
  ): string | null {
    const opcode = head.opcode
    const control = opcode >= 0x8

    if (head.reserved !== 0) return 'Reserved bits are set'
    if (head.masked !== expectMaskedFrames) {
      return head.masked ? 'Frame is masked' : 'Frame is not masked'
    }

    if (opcode > 2 && (opcode < 8 || opcode > 10)) {
      return 'Opcode is unknown'
    }

    if (control && !head.finalFragment) return 'Control frame is fragmented'
    if (control && head.shortLength > 125) return 'Control frame is too large'
    if (head.opcode === WebSocketOpcode.CONTINUATION && !fragmented) {
      return 'Continuation is unexpected'
    }

    if (!control && head.opcode !== 0 && fragmented) {
      return 'Fragment is missing'
    }

    return null
  }

  /**
   * Total byte size of the next WebSocket frame across prefix and incoming, or -1
   * @param prefix leftover bytes from earlier reads
   * @param incoming newly arrived bytes
   * @param expectMaskedFrames whether frames must carry a mask
   * @param maxFramePayloadLength payload cap in bytes
   */
  public static nextFrameLength(
    prefix: ByteBuf,
    incoming: ByteBuf,
    expectMaskedFrames: boolean,
    maxFramePayloadLength: number,
  ): number {
    const prefixLength = prefix.readableBytes
    const total = prefixLength + incoming.readableBytes
    if (total < 2) return -1

    const prefixBytes = prefix.array
    const prefixStart = prefix.arrayOffset + prefix.readerIndex
    const incomingBytes = incoming.array
    const incomingStart = incoming.arrayOffset + incoming.readerIndex

    const second = WebSocketFrameValidator.byteAcross(
      prefixBytes,
      prefixStart,
      prefixLength,
      incomingBytes,
      incomingStart,
      1,
    )
    const masked = (second & 0x80) !== 0
    if (masked !== expectMaskedFrames) return -1

    const shortLength = second & 0x7f
    const extended = shortLength === 126 ? 2 : shortLength === 127 ? 8 : 0
    const headerLength = 2 + extended + (masked ? 4 : 0)
    if (total < headerLength) return -1

    let payloadLength: number
    if (shortLength < 126) {
      payloadLength = shortLength
    } else if (shortLength === 126) {
      const byte2 = WebSocketFrameValidator.byteAcross(
        prefixBytes,
        prefixStart,
        prefixLength,
        incomingBytes,
        incomingStart,
        2,
      )
      const byte3 = WebSocketFrameValidator.byteAcross(
        prefixBytes,
        prefixStart,
        prefixLength,
        incomingBytes,
        incomingStart,
        3,
      )
      payloadLength = (byte2 << 8) | byte3
      if (payloadLength < 126) return -1
    } else {
      const byte2 = WebSocketFrameValidator.byteAcross(
        prefixBytes,
        prefixStart,
        prefixLength,
        incomingBytes,
        incomingStart,
        2,
      )
      if ((byte2 & 0x80) !== 0) return -1

      const byte3 = WebSocketFrameValidator.byteAcross(
        prefixBytes,
        prefixStart,
        prefixLength,
        incomingBytes,
        incomingStart,
        3,
      )
      const byte4 = WebSocketFrameValidator.byteAcross(
        prefixBytes,
        prefixStart,
        prefixLength,
        incomingBytes,
        incomingStart,
        4,
      )
      const byte5 = WebSocketFrameValidator.byteAcross(
        prefixBytes,
        prefixStart,
        prefixLength,
        incomingBytes,
        incomingStart,
        5,
      )
      const high = ((byte2 << 24) | (byte3 << 16) | (byte4 << 8) | byte5) >>> 0
      if (high > 0x1fffff) return -1

      const byte6 = WebSocketFrameValidator.byteAcross(
        prefixBytes,
        prefixStart,
        prefixLength,
        incomingBytes,
        incomingStart,
        6,
      )
      const byte7 = WebSocketFrameValidator.byteAcross(
        prefixBytes,
        prefixStart,
        prefixLength,
        incomingBytes,
        incomingStart,
        7,
      )
      const byte8 = WebSocketFrameValidator.byteAcross(
        prefixBytes,
        prefixStart,
        prefixLength,
        incomingBytes,
        incomingStart,
        8,
      )
      const byte9 = WebSocketFrameValidator.byteAcross(
        prefixBytes,
        prefixStart,
        prefixLength,
        incomingBytes,
        incomingStart,
        9,
      )
      const low = ((byte6 << 24) | (byte7 << 16) | (byte8 << 8) | byte9) >>> 0
      payloadLength = high * 0x100000000 + low
      if (payloadLength <= 0xffff) return -1
    }

    if (payloadLength > maxFramePayloadLength) return -1

    const frameLength = headerLength + payloadLength
    if (total < frameLength) return -1

    return frameLength
  }

  /**
   * Reads any 16 or 64 bit payload length, closing with 1009 if over limit
   * @param input buffer to peek into
   * @param index where the extended length starts
   * @param shortLength 126 or 127 means read further
   * @param maxFramePayloadLength payload cap in bytes
   */
  public static payloadLength(
    input: ByteBuf,
    index: number,
    shortLength: number,
    maxFramePayloadLength: number,
  ): number {
    if (shortLength === 126) {
      const length = input.getUint16(index)
      if (length < 126) {
        throw new CorruptedFrameError(
          'Frame length is not minimal',
          WebSocketCloseStatus.PROTOCOL_ERROR.code,
        )
      }

      if (length > maxFramePayloadLength) {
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

      if (length > BigInt(maxFramePayloadLength)) {
        throw new CorruptedFrameError(
          'Frame is too large',
          WebSocketCloseStatus.MESSAGE_TOO_BIG.code,
        )
      }

      return Number(length)
    }

    if (shortLength > maxFramePayloadLength) {
      throw new CorruptedFrameError(
        'Frame is too large',
        WebSocketCloseStatus.MESSAGE_TOO_BIG.code,
      )
    }

    return shortLength
  }

  /**
   * Parses the close code and UTF-8 reason, an empty payload meaning no code
   * @param payload raw close payload
   */
  public static parseClose(payload: Uint8Array): CloseWebSocketFrame {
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
      reason = WebSocketFrameValidator.utf8.decode(payload.subarray(2))
    } catch (cause) {
      throw new CorruptedFrameError(
        'Close reason is invalid',
        WebSocketCloseStatus.INVALID_PAYLOAD.code,
        { cause },
      )
    }

    return new CloseWebSocketFrame(status, reason)
  }

  /**
   * Rejects bad UTF-8 across single or fragmented text frames
   * @param payload text bytes, already unmasked
   * @param final whether the message ends here
   * @param textual whether an earlier text fragment is open
   */
  public checkText(
    payload: Uint8Array,
    final: boolean,
    textual: boolean,
  ): void {
    if (final && !textual) {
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
}
