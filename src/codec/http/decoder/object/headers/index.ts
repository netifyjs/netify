import type { ByteBuf } from '../../../../../buffer/index.ts'
import { RuntimeBytesHelper } from '../../../../../runtime/bytes/index.ts'
import type { RuntimeBytes } from '../../../../../runtime/types/index.ts'
import { DecoderError } from '../../../../error/index.ts'
import { HttpHeaders } from '../../../headers/index.ts'
import { HttpResponseStatus } from '../../../status/index.ts'
import { HttpDecoderError } from '../../error/index.ts'
import { HttpFraming } from '../framing/index.ts'

/**
 * Reads HTTP/1.x lines, header blocks, trailer blocks and framing metadata
 * @class
 */
export class HttpHeaderBlock {
  /**
   * Runtime byte helpers for UTF-8 line decoding
   */
  private static readonly bytes: RuntimeBytes = RuntimeBytesHelper.shared

  /**
   * Cap on the header or trailer block
   */
  private readonly maxHeaderSize: number

  /**
   * Cap on headers in one block
   */
  private readonly maxHeaderCount: number

  /**
   * Cap on trailers in one block
   */
  private readonly maxTrailerCount: number

  /**
   * Headers or trailers being filled in, or null
   */
  private headers: HttpHeaders | null

  /**
   * Running size of the block, checked against the cap
   */
  private headerSize: number

  /**
   * Number of headers or trailers seen in the current block
   */
  private headerCount: number

  /**
   * Header that might still get folded lines, or null
   */
  private pendingName: string | null

  /**
   * Value so far, including any folded lines
   */
  private pendingValue: string

  /**
   * Joined Content-Length values, or null
   */
  private lengths: string | null

  /**
   * Joined Transfer-Encoding values, or null
   */
  private codings: string | null

  /**
   * Host headers seen in the current header block
   */
  private hosts: number

  /**
   * Value of the Host header seen in the current block, or null
   */
  private hostValue: string | null

  /**
   * Readable bytes already searched for the end of a line
   */
  private scanned: number

  /**
   * Sets up header and trailer block tracking with the given caps
   * @param maxHeaderSize maximum total header bytes
   * @param maxHeaderCount maximum headers per message
   * @param maxTrailerCount maximum trailers per chunked message
   */
  public constructor(
    maxHeaderSize: number,
    maxHeaderCount: number,
    maxTrailerCount: number,
  ) {
    this.maxHeaderSize = maxHeaderSize
    this.maxHeaderCount = maxHeaderCount
    this.maxTrailerCount = maxTrailerCount
    this.headers = null
    this.headerSize = 0
    this.headerCount = 0
    this.pendingName = null
    this.pendingValue = ''
    this.lengths = null
    this.codings = null
    this.hosts = 0
    this.hostValue = null
    this.scanned = 0
  }

  /**
   * Active header or trailer collection
   */
  public get currentHeaders(): HttpHeaders {
    this.headers ??= new HttpHeaders()

    return this.headers
  }

  /**
   * Joined Content-Length header values, or null
   */
  public get contentLengths(): string | null {
    return this.lengths
  }

  /**
   * Joined Transfer-Encoding header values, or null
   */
  public get transferCodings(): string | null {
    return this.codings
  }

  /**
   * Number of Host headers seen in the block
   */
  public get hostCount(): number {
    return this.hosts
  }

  /**
   * Last Host header value seen in the block, or null
   */
  public get lastHost(): string | null {
    return this.hostValue
  }

  /**
   * Resets block state for a fresh set of headers or trailers
   * @param headers block to fill in
   */
  public begin(headers: HttpHeaders): void {
    this.headers = headers
    this.headerSize = 0
    this.headerCount = 0
    this.pendingName = null
    this.pendingValue = ''
    this.lengths = null
    this.codings = null
    this.hosts = 0
    this.hostValue = null
  }

  /**
   * Loads state produced by the direct zero-copy head parser
   * @param headers parsed headers instance
   * @param headerSize total raw header bytes consumed
   * @param headerCount count of parsed header lines
   * @param lengths joined Content-Length values, or null
   * @param codings joined Transfer-Encoding values, or null
   * @param hosts count of Host headers
   * @param hostValue last Host header value, or null
   */
  public load(
    headers: HttpHeaders,
    headerSize: number,
    headerCount: number,
    lengths: string | null,
    codings: string | null,
    hosts: number,
    hostValue: string | null,
  ): void {
    this.headers = headers
    this.headerSize = headerSize
    this.headerCount = headerCount
    this.pendingName = null
    this.pendingValue = ''
    this.lengths = lengths
    this.codings = codings
    this.hosts = hosts
    this.hostValue = hostValue
    this.scanned = 0
  }

  /**
   * Clears the incremental line scan offset
   */
  public resetScanned(): void {
    this.scanned = 0
  }

  /**
   * Waits for the blank line, then parses every header in the block at once
   * @param input bytes gathered so far
   * @param strict whether CRLF is required and folding is refused
   * @param trailers whether the block holds chunked trailers
   */
  public readBlock(
    input: ByteBuf,
    strict: boolean,
    trailers: boolean,
  ): boolean {
    const limit = this.maxHeaderSize - this.headerSize
    const end = this.blockEnd(input, limit + 2)
    if (end === -1) {
      if (input.readableBytes > limit + 2) {
        throw new HttpDecoderError(
          'Header is too large',
          HttpResponseStatus.REQUEST_HEADER_FIELDS_TOO_LARGE,
        )
      }

      return false
    }

    const size = end - input.readerIndex
    if (size > limit + 2) {
      throw new HttpDecoderError(
        'Header is too large',
        HttpResponseStatus.REQUEST_HEADER_FIELDS_TOO_LARGE,
      )
    }

    const bytes = input.array
    const base = input.arrayOffset
    let cursor = input.readerIndex
    input.skipBytes(size)

    while (cursor < end) {
      let lineEnd = cursor
      while (lineEnd < end && bytes[base + lineEnd] !== 0x0a) lineEnd += 1

      const rawLength = lineEnd - cursor
      const hasCr = rawLength > 0 && bytes[base + lineEnd - 1] === 0x0d
      if (strict && !hasCr) throw new DecoderError('Header is invalid')

      const contentLength = hasCr ? rawLength - 1 : rawLength
      if (contentLength > this.maxHeaderSize - this.headerSize) {
        throw new HttpDecoderError(
          'Header is too large',
          HttpResponseStatus.REQUEST_HEADER_FIELDS_TOO_LARGE,
        )
      }

      this.headerSize += rawLength + 1
      if (contentLength === 0) {
        this.commitHeader(trailers)
        return true
      }

      const line = HttpHeaderBlock.bytes.utf8Slice(
        bytes,
        base + cursor,
        base + cursor + contentLength,
      )
      const first = bytes[base + cursor] ?? 0
      if (first === 0x20 || first === 0x09) {
        if (strict) throw new DecoderError('Header is invalid')
        this.foldHeader(line)
      } else {
        this.commitHeader(trailers)
        this.startHeader(line, trailers)
      }

      cursor = lineEnd + 1
    }

    return false
  }

  /**
   * Reads up to LF, dropping an optional CR, or null
   * @param input bytes gathered so far
   * @param limit line length cap, not counting the ending
   * @param error message for going over the cap
   * @param status reply for an overlong line, or null
   * @param strictCrLf whether a CR before LF is required
   * @param badEnding message for a missing CR
   */
  public readLine(
    input: ByteBuf,
    limit: number,
    error: string,
    status: HttpResponseStatus | null = null,
    strictCrLf = false,
    badEnding: string = error,
  ): string | null {
    const end = input.indexOf(0x0a, input.readerIndex + this.scanned)
    if (end === -1) {
      this.scanned = input.readableBytes
      if (input.readableBytes > limit + 1) {
        throw HttpHeaderBlock.overlong(error, status)
      }

      return null
    }

    this.scanned = 0

    const length = end - input.readerIndex
    const carriage = length > 0 && input.getUint8(end - 1) === 0x0d
    if (strictCrLf && !carriage) throw new DecoderError(badEnding)

    const size = carriage ? length - 1 : length
    if (size > limit) throw HttpHeaderBlock.overlong(error, status)

    const line = input.readString(size)
    input.skipBytes(length - size + 1)
    return line
  }

  /**
   * Index right after the blank line, or -1
   * @param input bytes to scan
   * @param maxBytes most unread bytes to inspect
   */
  private blockEnd(input: ByteBuf, maxBytes: number): number {
    const limitEnd = Math.min(input.writerIndex, input.readerIndex + maxBytes)
    let start = input.readerIndex + this.scanned

    while (start < limitEnd) {
      const newline = input.indexOf(0x0a, start, limitEnd)
      if (newline === -1) break

      const length = newline - start
      if (length === 0 || (length === 1 && input.getUint8(start) === 0x0d)) {
        this.scanned = 0
        return newline + 1
      }

      start = newline + 1
    }

    this.scanned = start - input.readerIndex
    return -1
  }

  /**
   * Handles obsolete line folding by joining it onto the last header
   * @param line continuation starting with a space or tab
   */
  private foldHeader(line: string): void {
    const value = HttpHeaders.trim(line)
    const name = this.pendingName
    if (name === null || HttpFraming.shared.isFraming(name)) {
      throw new DecoderError('Header is invalid')
    }

    if (!HttpHeaders.isValidValue(value)) {
      throw new DecoderError('Header is invalid')
    }

    this.pendingValue = `${this.pendingValue} ${value}`
  }

  /**
   * Splits a name: value line and holds it in case folded lines follow
   * @param line one header line
   * @param trailers whether the block holds chunked trailers
   */
  private startHeader(line: string, trailers: boolean): void {
    const colon = line.indexOf(':')
    const name = line.slice(0, Math.max(colon, 0))
    const value = HttpHeaders.trim(line.slice(colon + 1))
    if (colon <= 0 || !HttpHeaders.isValidName(name)) {
      throw new DecoderError('Header is invalid')
    }

    if (!HttpHeaders.isValidValue(value)) {
      throw new DecoderError('Header is invalid')
    }

    this.headerCount += 1
    const maxCount = trailers ? this.maxTrailerCount : this.maxHeaderCount
    if (this.headerCount > maxCount) {
      if (trailers) throw new DecoderError('Too many trailers')

      throw new HttpDecoderError(
        'Too many headers',
        HttpResponseStatus.REQUEST_HEADER_FIELDS_TOO_LARGE,
      )
    }

    this.pendingName = name
    this.pendingValue = value
  }

  /**
   * Moves the pending header into the block
   * @param trailers whether the block holds chunked trailers
   */
  private commitHeader(trailers: boolean): void {
    const name = this.pendingName
    if (name === null) return
    const value = this.pendingValue

    this.currentHeaders.append(name, value)
    if (!trailers) this.noteFraming(name, value)
    this.pendingName = null
    this.pendingValue = ''
  }

  /**
   * Keeps the body framing and Host headers
   * @param name header name as sent
   * @param value header value
   */
  private noteFraming(name: string, value: string): void {
    const size = name.length
    if (size !== 4 && size !== 14 && size !== 17) return

    const key = name.toLowerCase()
    if (key === 'host') {
      this.hosts += 1
      this.hostValue = value
    } else if (key === 'content-length') {
      this.lengths = this.lengths === null ? value : `${this.lengths},${value}`
    } else if (key === 'transfer-encoding') {
      this.codings = this.codings === null ? value : `${this.codings},${value}`
    }
  }

  /**
   * Error for an overlong line
   * @param error message to carry
   * @param status status to reply with, or null
   */
  private static overlong(
    error: string,
    status: HttpResponseStatus | null,
  ): DecoderError {
    return status === null
      ? new DecoderError(error)
      : new HttpDecoderError(error, status)
  }
}
