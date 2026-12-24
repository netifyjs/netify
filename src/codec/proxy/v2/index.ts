import type { ByteBuf } from '../../../buffer/index.ts'
import { DecoderError } from '../../../error/index.ts'
import type { ParsedProxyHeader } from '../parsed/index.ts'

/**
 * Parses HAProxy PROXY protocol v2 binary headers
 * @class
 */
export class ProxyV2Parser {
  /**
   * Fixed PROXY v2 prefix size before address bytes and TLVs
   */
  public static readonly fixedLength: number = 16

  /**
   * PROXY v2 12-byte binary signature
   */
  public static readonly signature: Uint8Array = Uint8Array.of(
    0x0d,
    0x0a,
    0x0d,
    0x0a,
    0x00,
    0x0d,
    0x0a,
    0x51,
    0x55,
    0x49,
    0x54,
    0x0a,
  )

  /**
   * Shared UTF-8 decoder for v2 Unix socket paths
   */
  private static readonly utf8Decoder: TextDecoder = new TextDecoder('utf-8')

  /**
   * Maximum total header size in bytes
   */
  private readonly maxHeaderLength: number

  /**
   * Sets up a v2 parser with the configured header cap
   * @param maxHeaderLength configured byte cap
   */
  public constructor(maxHeaderLength: number) {
    this.maxHeaderLength = maxHeaderLength
  }

  /**
   * Parses a PROXY v2 binary header, or null
   * @param input buffered bytes starting with the v2 signature
   */
  public parse(input: ByteBuf): ParsedProxyHeader | null {
    const readable = input.readableBytes
    if (readable < ProxyV2Parser.fixedLength) return null

    const bytes = input.array
    const start = input.arrayOffset + input.readerIndex
    const versionCommand = bytes[start + 12] ?? 0
    const version = versionCommand >>> 4
    const command = versionCommand & 0x0f
    if (version !== 2 || (command !== 0 && command !== 1)) {
      throw new DecoderError('Proxy header is invalid')
    }

    const familyProtocol = bytes[start + 13] ?? 0
    const family = familyProtocol >>> 4
    const protocol = familyProtocol & 0x0f
    if (family > 3 || protocol > 2) {
      throw new DecoderError('Proxy header is invalid')
    }

    const bodyLength =
      ((bytes[start + 14] ?? 0) << 8) | (bytes[start + 15] ?? 0)
    const totalLength = ProxyV2Parser.fixedLength + bodyLength
    if (totalLength > this.maxHeaderLength) {
      throw new DecoderError('Proxy header is too large')
    }

    if (readable < totalLength) return null

    if (command === 0 || (family === 0 && protocol === 0)) {
      return {
        address: {
          sourceAddress: '',
          sourcePort: 0,
          destinationAddress: '',
          destinationPort: 0,
          version: 2,
          local: true,
        },
        length: totalLength,
      }
    }

    const bodyStart = start + ProxyV2Parser.fixedLength
    if (family === 1 && (protocol === 1 || protocol === 2)) {
      if (bodyLength < 12) throw new DecoderError('Proxy header is invalid')

      return {
        address: {
          sourceAddress: ProxyV2Parser.formatIPv4(bytes, bodyStart),
          sourcePort:
            ((bytes[bodyStart + 8] ?? 0) << 8) | (bytes[bodyStart + 9] ?? 0),
          destinationAddress: ProxyV2Parser.formatIPv4(bytes, bodyStart + 4),
          destinationPort:
            ((bytes[bodyStart + 10] ?? 0) << 8) | (bytes[bodyStart + 11] ?? 0),
          version: 2,
          local: false,
        },
        length: totalLength,
      }
    }

    if (family === 2 && (protocol === 1 || protocol === 2)) {
      if (bodyLength < 36) throw new DecoderError('Proxy header is invalid')

      return {
        address: {
          sourceAddress: ProxyV2Parser.formatIPv6(bytes, bodyStart),
          sourcePort:
            ((bytes[bodyStart + 32] ?? 0) << 8) | (bytes[bodyStart + 33] ?? 0),
          destinationAddress: ProxyV2Parser.formatIPv6(bytes, bodyStart + 16),
          destinationPort:
            ((bytes[bodyStart + 34] ?? 0) << 8) | (bytes[bodyStart + 35] ?? 0),
          version: 2,
          local: false,
        },
        length: totalLength,
      }
    }

    if (family === 3 && (protocol === 1 || protocol === 2)) {
      if (bodyLength < 216) throw new DecoderError('Proxy header is invalid')

      return {
        address: {
          sourceAddress: ProxyV2Parser.readCString(bytes, bodyStart, 108),
          sourcePort: 0,
          destinationAddress: ProxyV2Parser.readCString(
            bytes,
            bodyStart + 108,
            108,
          ),
          destinationPort: 0,
          version: 2,
          local: false,
        },
        length: totalLength,
      }
    }

    throw new DecoderError('Proxy header is invalid')
  }

  /**
   * Formats 4 IPv4 bytes in dotted decimal notation
   * @param bytes backing byte array
   * @param offset index of the first IPv4 byte
   */
  private static formatIPv4(bytes: Uint8Array, offset: number): string {
    return `${String(bytes[offset] ?? 0)}.${String(bytes[offset + 1] ?? 0)}.${String(bytes[offset + 2] ?? 0)}.${String(bytes[offset + 3] ?? 0)}`
  }

  /**
   * Formats 16 IPv6 bytes in canonical compressed text
   * @param bytes backing byte array
   * @param offset index of the first IPv6 byte
   */
  private static formatIPv6(bytes: Uint8Array, offset: number): string {
    const hextets = new Array<number>(8)
    for (let index = 0; index < 8; index++) {
      const at = offset + index * 2
      hextets[index] = ((bytes[at] ?? 0) << 8) | (bytes[at + 1] ?? 0)
    }

    let bestStart = -1
    let bestLength = 1
    let runStart = -1
    for (let index = 0; index < 8; index++) {
      if (hextets[index] === 0) {
        if (runStart === -1) runStart = index
        const length = index - runStart + 1
        if (length > bestLength) {
          bestStart = runStart
          bestLength = length
        }
      } else {
        runStart = -1
      }
    }

    if (bestStart === -1) {
      return hextets.map((part: number): string => part.toString(16)).join(':')
    }

    const left = hextets
      .slice(0, bestStart)
      .map((part: number): string => part.toString(16))
      .join(':')
    const right = hextets
      .slice(bestStart + bestLength)
      .map((part: number): string => part.toString(16))
      .join(':')
    return `${left}::${right}`
  }

  /**
   * Reads a NUL-terminated UTF-8 string from a fixed slice
   * @param bytes backing byte array
   * @param offset start index
   * @param length slice length
   */
  private static readCString(
    bytes: Uint8Array,
    offset: number,
    length: number,
  ): string {
    let end = offset
    const limit = offset + length
    while (end < limit && bytes[end] !== 0) end += 1

    return ProxyV2Parser.utf8Decoder.decode(bytes.subarray(offset, end))
  }
}
