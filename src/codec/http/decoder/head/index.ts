import type { ByteBuf } from '../../../../buffer/index.ts'
import { RuntimeBytesHelper } from '../../../../runtime/bytes/index.ts'
import type { RuntimeBytes } from '../../../../runtime/types/index.ts'
import { DecoderError } from '../../../../error/index.ts'
import { HttpHeaders } from '../../headers/index.ts'
import type { HttpMessage } from '../../message/head/index.ts'
import type { HttpObject } from '../../message/index.ts'
import { LastHttpContent } from '../../message/last/index.ts'
import { HttpRequest } from '../../message/request/index.ts'
import { HttpResponseStatus } from '../../status/index.ts'
import { HttpDecoderError } from '../error/index.ts'
import type { HttpObjectDecoder } from '../decoder/index.ts'
import { HttpFraming } from '../framing/index.ts'
import type { HttpHeaderBlock } from '../headers/index.ts'
import { HttpHeaderNames } from '../names/index.ts'

/**
 * Parses an HTTP/1.x start line and header block straight off raw bytes in one pass
 * @class
 */
export class HttpHeadBytes {
  /**
   * Runtime byte helpers cached for header value slicing
   */
  private static readonly bytes: RuntimeBytes = RuntimeBytesHelper.shared

  /**
   * Cap on the request or status line
   */
  private readonly maxInitialLineLength: number

  /**
   * Cap on the header block
   */
  private readonly maxHeaderSize: number

  /**
   * Cap on headers in one block
   */
  private readonly maxHeaderCount: number

  /**
   * Head produced by the latest fast parse, or null
   */
  private parsedMessage: HttpMessage | null

  /**
   * Sets up a zero-copy head parser with the decoder's limits
   * @param maxInitialLineLength cap on the start line
   * @param maxHeaderSize cap on the header block
   * @param maxHeaderCount cap on header lines per message
   */
  public constructor(
    maxInitialLineLength: number,
    maxHeaderSize: number,
    maxHeaderCount: number,
  ) {
    this.maxInitialLineLength = maxInitialLineLength
    this.maxHeaderSize = maxHeaderSize
    this.maxHeaderCount = maxHeaderCount
    this.parsedMessage = null
  }

  /**
   * Returns and clears the message created by the last parse call, or null
   */
  public takeMessage(): HttpMessage | null {
    const message = this.parsedMessage
    this.parsedMessage = null
    return message
  }

  /**
   * Parses a head straight off raw bytes in one pass
   * @param input bytes gathered so far
   * @param strict whether CRLF is required and folding is refused
   * @param decoder owner that builds the start-line message
   * @param block target block populated on full or partial strict parse
   * @param out receives bodyless requests emitted directly
   */
  public parse(
    input: ByteBuf,
    strict: boolean,
    decoder: HttpObjectDecoder,
    block: HttpHeaderBlock,
    out: HttpObject[],
  ): -1 | 0 | 1 | 2 | 3 {
    const bytes = input.array
    const base = input.arrayOffset
    const start = input.readerIndex
    const limit = input.writerIndex
    const absLimit = base + limit
    const maxLine = this.maxInitialLineLength

    const lineBound = Math.min(limit, start + maxLine + 2)
    const absLineLf = HttpHeaderNames.shared.findLf(
      bytes,
      base + start,
      base + lineBound,
      absLimit,
    )
    if (absLineLf === -1) {
      if (limit - start > maxLine + 1) {
        throw new HttpDecoderError(
          'Line is too long',
          HttpResponseStatus.REQUEST_URI_TOO_LONG,
        )
      }

      return 0
    }

    const lineLf = absLineLf - base
    const hasCr = lineLf > start && bytes[absLineLf - 1] === 0x0d
    if (strict && !hasCr) throw new DecoderError('Request line is invalid')

    const lineEnd = hasCr ? lineLf - 1 : lineLf
    const lineLength = lineEnd - start
    if (lineLength === 0) return -1
    if (lineLength > maxLine) {
      throw new HttpDecoderError(
        'Line is too long',
        HttpResponseStatus.REQUEST_URI_TOO_LONG,
      )
    }

    const message = decoder.parseStartLine(bytes, base + start, base + lineEnd)
    const headers = message.headers
    const table = HttpHeaders.tokenTable
    const maxHeaders = this.maxHeaderSize
    const maxCount = this.maxHeaderCount
    let cursor = lineLf + 1
    let headerSize = 0
    let headerCount = 0
    let lengths: string | null = null
    let codings: string | null = null
    let hosts = 0
    let hostValue: string | null = null
    let hasUpgrade = false

    while (cursor < limit) {
      const absStart = base + cursor
      const first = bytes[absStart] ?? 0
      if (
        first === 0x0d &&
        cursor + 1 < limit &&
        bytes[absStart + 1] === 0x0a &&
        headerSize <= maxHeaders
      ) {
        headerSize += 2
        input.readerIndex = cursor + 2
        if (
          lengths === null &&
          codings === null &&
          message instanceof HttpRequest &&
          !hasUpgrade
        ) {
          HttpFraming.shared.validateHost(message, hosts, hostValue)
          out.push(message)
          out.push(LastHttpContent.emptyLast)
          return 3
        }

        this.parsedMessage = message
        block.load(
          headers,
          headerSize,
          headerCount,
          lengths,
          codings,
          hosts,
          hostValue,
        )
        return 1
      }

      if (first === 0x20 || first === 0x09) {
        if (strict) throw new DecoderError('Header is invalid')
        return -1
      }

      const budget = maxHeaders - headerSize
      const lineLimit = Math.min(limit, cursor + budget + 2)
      const absLf = HttpHeaderNames.shared.findLf(
        bytes,
        absStart,
        base + lineLimit,
        absLimit,
      )
      if (absLf === -1) {
        if (limit - cursor > budget + 1) {
          throw new HttpDecoderError(
            'Header is too large',
            HttpResponseStatus.REQUEST_HEADER_FIELDS_TOO_LARGE,
          )
        }

        if (!strict) return -1

        input.readerIndex = cursor
        this.parsedMessage = message
        block.load(
          headers,
          headerSize,
          headerCount,
          lengths,
          codings,
          hosts,
          hostValue,
        )
        return 2
      }

      const lf = absLf - base
      const rawLength = lf - cursor
      const cr = rawLength > 0 && bytes[absLf - 1] === 0x0d
      if (strict && !cr) throw new DecoderError('Header is invalid')

      const contentLength = cr ? rawLength - 1 : rawLength
      if (contentLength > budget) {
        throw new HttpDecoderError(
          'Header is too large',
          HttpResponseStatus.REQUEST_HEADER_FIELDS_TOO_LARGE,
        )
      }

      headerSize += rawLength + 1
      if (contentLength === 0) {
        input.readerIndex = lf + 1
        if (
          lengths === null &&
          codings === null &&
          message instanceof HttpRequest &&
          !hasUpgrade
        ) {
          HttpFraming.shared.validateHost(message, hosts, hostValue)
          out.push(message)
          out.push(LastHttpContent.emptyLast)
          return 3
        }

        this.parsedMessage = message
        block.load(
          headers,
          headerSize,
          headerCount,
          lengths,
          codings,
          hosts,
          hostValue,
        )
        return 1
      }

      const absEnd = absStart + contentLength
      let colon = absStart
      let hasUpper = false
      while (colon < absEnd) {
        const byte = bytes[colon] ?? 0
        if (byte === 0x3a) break
        if (byte >= 128 || table[byte] !== 1) {
          throw new DecoderError('Header is invalid')
        }

        if (byte >= 0x41 && byte <= 0x5a) hasUpper = true
        colon += 1
      }

      if (colon === absStart || colon >= absEnd) {
        throw new DecoderError('Header is invalid')
      }

      let valueStart = colon + 1
      while (valueStart < absEnd) {
        const byte = bytes[valueStart] ?? 0
        if (byte !== 0x20 && byte !== 0x09) break
        valueStart += 1
      }

      let valueEnd = absEnd
      while (valueEnd > valueStart) {
        const byte = bytes[valueEnd - 1] ?? 0
        if (byte !== 0x20 && byte !== 0x09) break
        valueEnd -= 1
      }

      let high = 0
      for (let index = valueStart; index < valueEnd; index++) {
        const byte = bytes[index] ?? 0
        if ((byte < 0x20 && byte !== 0x09) || byte === 0x7f) {
          throw new DecoderError('Header is invalid')
        }

        high |= byte
      }

      const ascii = (high & 0x80) === 0
      const value =
        valueStart === valueEnd
          ? ''
          : ascii
            ? HttpHeadBytes.bytes.latin1Slice(bytes, valueStart, valueEnd)
            : HttpHeadBytes.bytes.utf8Slice(bytes, valueStart, valueEnd)
      const nameLength = colon - absStart
      const firstByte = bytes[absStart] ?? 0
      const headerNames = HttpHeaderNames.shared
      let name: string
      let key: string
      let bit: number
      if (hasUpper) {
        const known = headerNames.matchUpper(
          bytes,
          absStart,
          nameLength,
          firstByte,
        )
        if (known !== null) {
          name = known[0]
          key = known[1]
          bit = known[2]
        } else {
          name = HttpHeadBytes.bytes.latin1Slice(bytes, absStart, colon)
          key = name.toLowerCase()
          bit = -1
        }
      } else {
        name = headerNames.matchLower(bytes, absStart, colon, firstByte)
        key = name
        bit = headerNames.lastBit
      }

      headerCount += 1
      if (headerCount > maxCount) {
        throw new HttpDecoderError(
          'Too many headers',
          HttpResponseStatus.REQUEST_HEADER_FIELDS_TOO_LARGE,
        )
      }

      headers.appendParsed(key, name, value, ascii, bit)
      if (key === 'host') {
        hosts += 1
        hostValue = value
      } else if (key === 'content-length') {
        lengths = lengths === null ? value : `${lengths},${value}`
      } else if (key === 'transfer-encoding') {
        codings = codings === null ? value : `${codings},${value}`
      } else if (key === 'upgrade') {
        hasUpgrade = true
      }

      cursor = lf + 1
    }

    if (!strict) return -1

    input.readerIndex = cursor
    this.parsedMessage = message
    block.load(
      headers,
      headerSize,
      headerCount,
      lengths,
      codings,
      hosts,
      hostValue,
    )
    return 2
  }
}
