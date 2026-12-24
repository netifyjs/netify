import { isIPv4, isIPv6 } from 'node:net'

import type { ByteBuf } from '../../../buffer/index.ts'
import { DecoderError } from '../../../error/index.ts'
import type { ParsedProxyHeader } from '../parsed/index.ts'

/**
 * Parses HAProxy PROXY protocol v1 text headers
 * @class
 */
export class ProxyV1Parser {
  /**
   * PROXY v1 magic bytes
   */
  public static readonly signature: Uint8Array = Uint8Array.of(
    0x50,
    0x52,
    0x4f,
    0x58,
    0x59,
    0x20,
  )

  /**
   * Longest legal PROXY v1 line including CRLF
   */
  private static readonly maxLength: number = 107

  /**
   * Decimal port syntax without leading zeros
   */
  private static readonly portPattern: RegExp = /^(0|[1-9][0-9]{0,4})$/

  /**
   * Shared ASCII decoder for v1 headers
   */
  private static readonly asciiDecoder: TextDecoder = new TextDecoder('ascii')

  /**
   * Effective line length limit in bytes
   */
  private readonly maxLine: number

  /**
   * Sets up a v1 parser with the configured header cap
   * @param maxHeaderLength configured byte cap
   */
  public constructor(maxHeaderLength: number) {
    this.maxLine = Math.min(ProxyV1Parser.maxLength, maxHeaderLength)
  }

  /**
   * Parses a PROXY v1 text header, or null
   * @param input buffered bytes starting with PROXY space
   */
  public parse(input: ByteBuf): ParsedProxyHeader | null {
    const maxLine = this.maxLine
    const readable = input.readableBytes
    const bytes = input.array
    const start = input.arrayOffset + input.readerIndex
    const searchLimit = Math.min(readable, maxLine)

    let lfIndex = -1
    for (let index = 0; index < searchLimit; index++) {
      if (bytes[start + index] === 0x0a) {
        lfIndex = index
        break
      }
    }

    if (lfIndex === -1) {
      if (readable >= maxLine) {
        throw new DecoderError('Proxy header is too large')
      }

      return null
    }

    if (lfIndex === 0 || bytes[start + lfIndex - 1] !== 0x0d) {
      throw new DecoderError('Proxy header is invalid')
    }

    const lineLength = lfIndex - 1
    for (let index = 0; index < lineLength; index++) {
      const byte = bytes[start + index] ?? 0
      if (byte < 0x20 || byte >= 0x7f) {
        throw new DecoderError('Proxy header is invalid')
      }
    }

    const line = ProxyV1Parser.asciiDecoder.decode(
      bytes.subarray(start, start + lineLength),
    )
    const parts = line.split(' ')
    const family = parts[1]

    if (family === 'UNKNOWN') {
      return {
        address: {
          sourceAddress: '',
          sourcePort: 0,
          destinationAddress: '',
          destinationPort: 0,
          version: 1,
          local: true,
        },
        length: lfIndex + 1,
      }
    }

    if ((family !== 'TCP4' && family !== 'TCP6') || parts.length !== 6) {
      throw new DecoderError('Proxy header is invalid')
    }

    const sourceAddress = parts[2] ?? ''
    const destinationAddress = parts[3] ?? ''
    const sourcePortText = parts[4] ?? ''
    const destinationPortText = parts[5] ?? ''
    const validAddress = family === 'TCP4' ? isIPv4 : isIPv6
    if (!validAddress(sourceAddress) || !validAddress(destinationAddress)) {
      throw new DecoderError('Proxy header is invalid')
    }

    const sourcePort = ProxyV1Parser.parsePort(sourcePortText)
    const destinationPort = ProxyV1Parser.parsePort(destinationPortText)

    return {
      address: {
        sourceAddress,
        sourcePort,
        destinationAddress,
        destinationPort,
        version: 1,
        local: false,
      },
      length: lfIndex + 1,
    }
  }

  /**
   * Parses a decimal TCP or UDP port
   * @param text port digits
   */
  private static parsePort(text: string): number {
    if (!ProxyV1Parser.portPattern.test(text)) {
      throw new DecoderError('Proxy header is invalid')
    }

    const port = Number(text)
    if (port < 0 || port > 65535) {
      throw new DecoderError('Proxy header is invalid')
    }

    return port
  }
}
