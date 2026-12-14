import { isIPv6 } from 'node:net'

import type { HttpObject } from '../../message/index.ts'
import type { HandlerContext } from '../../../../channel/context/index.ts'
import { ByteToMessageDecoder } from '../../../decoder/index.ts'
import { DecoderError } from '../../../error/index.ts'
import { HttpDecoderError } from '../error/index.ts'
import { HttpResponseStatus } from '../../status/index.ts'
import { HttpHeaders } from '../../headers/index.ts'
import { HttpContent } from '../../message/content/index.ts'
import type { HttpMessage } from '../../message/head/index.ts'
import { LastHttpContent } from '../../message/last/index.ts'
import { HttpRequest } from '../../message/request/index.ts'
import type { ByteBuf } from '../../../../buffer/index.ts'
import { RuntimeBytesHelper } from '../../../../runtime/bytes/index.ts'
import type { RuntimeBytes } from '../../../../runtime/types/index.ts'
import { HeadDeadline } from '../deadline/index.ts'

/**
 * Size limits for HttpObjectDecoder
 */
export type HttpDecoderOptions = {
  /**
   * Longest first line in bytes, 4096 by default
   */
  readonly maxInitialLineLength?: number

  /**
   * Header block cap in bytes, 8192 by default
   */
  readonly maxHeaderSize?: number

  /**
   * Biggest chunk piece passed on
   */
  readonly maxChunkSize?: number

  /**
   * Ms a head gets to arrive in full, off by default
   */
  readonly headerTimeout?: number

  /**
   * Maximum header lines per message, 100 by default
   */
  readonly maxHeaderCount?: number

  /**
   * Maximum trailer lines per chunked message, 32 by default
   */
  readonly maxTrailerCount?: number
}

/**
 * Which part of the message the decoder expects next
 */
type DecoderState =
  | 'initial'
  | 'headers'
  | 'fixed'
  | 'chunkSize'
  | 'chunkData'
  | 'chunkEnd'
  | 'trailers'
  | 'untilClose'
  | 'upgraded'
  | 'bad'

/**
 * How the end of the body is found
 */
type BodyMode = 'none' | 'fixed' | 'chunked' | 'close'

/**
 * Shared state machine for reading HTTP/1.x heads and bodies
 * @class
 */
export abstract class HttpObjectDecoder extends ByteToMessageDecoder<HttpObject> {
  /**
   * 4 KiB
   */
  public static readonly defaultMaxInitialLineLength: number = 4096

  /**
   * 8 KiB
   */
  public static readonly defaultMaxHeaderSize: number = 8192

  /**
   * 8 KiB
   */
  public static readonly defaultMaxChunkSize: number = 8192

  /**
   * Default cap on headers per message
   */
  public static readonly defaultMaxHeaderCount: number = 100

  /**
   * Default cap on trailers per chunked message
   */
  public static readonly defaultMaxTrailerCount: number = 32

  /**
   * Runtime byte helpers cached for HTTP line and header decoding
   */
  protected static readonly bytes: RuntimeBytes = RuntimeBytesHelper.shared

  /**
   * Most leading blank lines allowed before a request or status line
   */
  private static readonly maxBlankLines: number = 4

  /**
   * Allowed ASCII bytes in an RFC 3986 reg-name outside percent encodings
   */
  private static readonly hostTable: Uint8Array =
    HttpObjectDecoder.buildHostTable()

  /**
   * Cap on the request or status line
   */
  private readonly maxInitialLineLength: number

  /**
   * Cap on the header or trailer block
   */
  private readonly maxHeaderSize: number

  /**
   * Biggest chunk piece passed on
   */
  private readonly maxChunkSize: number

  /**
   * Cap on headers in one block
   */
  private readonly maxHeaderCount: number

  /**
   * Cap on trailers in one block
   */
  private readonly maxTrailerCount: number

  /**
   * Clock on a head that's still arriving, or null
   */
  private readonly deadline: HeadDeadline | null

  /**
   * Current state, bad once something has gone wrong
   */
  private state: DecoderState

  /**
   * Head of the message in progress, or null
   */
  private message: HttpMessage | null

  /**
   * Headers or trailers being filled in
   */
  private headers: HttpHeaders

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
   * Bytes left in a fixed body or the current chunk
   */
  private remaining: number

  /**
   * Readable bytes already searched for the end of a line
   */
  private scanned: number

  /**
   * Leading blank lines skipped before the current head
   */
  private blankLines: number

  /**
   * Holds decoding after the current upgrade request finishes
   */
  private pauseAfterMessage: boolean

  /**
   * Stops the current decode loop after an upgrade request completes
   */
  private paused: boolean

  /**
   * Sets up a decoder with the given limits
   * @param options defaults are used for anything left out
   */
  public constructor(options: HttpDecoderOptions = {}) {
    super({ pooled: false })

    const reason = this.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    this.maxInitialLineLength =
      options.maxInitialLineLength ??
      HttpObjectDecoder.defaultMaxInitialLineLength
    this.maxHeaderSize =
      options.maxHeaderSize ?? HttpObjectDecoder.defaultMaxHeaderSize
    this.maxChunkSize =
      options.maxChunkSize ?? HttpObjectDecoder.defaultMaxChunkSize
    this.maxHeaderCount =
      options.maxHeaderCount ?? HttpObjectDecoder.defaultMaxHeaderCount
    this.maxTrailerCount =
      options.maxTrailerCount ?? HttpObjectDecoder.defaultMaxTrailerCount
    this.deadline =
      options.headerTimeout === undefined || options.headerTimeout === 0
        ? null
        : new HeadDeadline(
            options.headerTimeout,
            (context: HandlerContext): void => {
              this.expire(context)
            },
          )
    this.state = 'initial'
    this.message = null
    this.headers = new HttpHeaders()
    this.headerSize = 0
    this.headerCount = 0
    this.pendingName = null
    this.pendingValue = ''
    this.lengths = null
    this.codings = null
    this.hosts = 0
    this.hostValue = null
    this.remaining = 0
    this.scanned = 0
    this.blankLines = 0
    this.pauseAfterMessage = false
    this.paused = false
  }

  /**
   * Each limit has to be a positive whole number, and the timeout one a timer can hold
   * @param options what the caller passed in
   */
  private refusal(options: HttpDecoderOptions): string | null {
    const limits = [
      options.maxInitialLineLength,
      options.maxHeaderSize,
      options.maxChunkSize,
      options.maxHeaderCount,
      options.maxTrailerCount,
    ]

    for (const limit of limits) {
      if (limit === undefined) continue
      if (!Number.isInteger(limit) || limit <= 0) return 'Limit is invalid'
    }

    const timeout = options.headerTimeout ?? 0
    if (!(timeout >= 0 && timeout <= HeadDeadline.longest)) {
      return 'Timeout is invalid'
    }

    return null
  }

  /**
   * Wraps up a body that runs to the close
   * @param context where the last chunk or error goes
   */
  public override channelInactive(context: HandlerContext): void {
    if (this.pendingBytes === 0) {
      const ending = this.ending()
      if (ending instanceof DecoderError) {
        context.fireExceptionCaught(ending)
      } else if (ending !== null) {
        context.fireChannelRead(ending)
      }
    }

    super.channelInactive(context)
    this.deadline?.cancel()
  }

  /**
   * Stops the head clock on the way out
   * @param context its slot, on the way out
   */
  public override handlerRemoved(context: HandlerContext): void {
    this.deadline?.cancel()
    super.handlerRemoved(context)
  }

  /**
   * Error for a head that took too long
   */
  private static late(): HttpDecoderError {
    return new HttpDecoderError(
      'Header timed out',
      HttpResponseStatus.REQUEST_TIMEOUT,
    )
  }

  /**
   * Stops decoding for good once a head runs out of time
   * @param context where the error and the close go
   */
  private expire(context: HandlerContext): void {
    this.state = 'bad'
    this.message = null

    this.timedOut(context, HttpObjectDecoder.late())
  }

  /**
   * Gives up on a head that took too long
   * @param context where the error and the close go
   * @param error carries a 408
   */
  protected timedOut(context: HandlerContext, error: HttpDecoderError): void {
    context.fireExceptionCaught(error)
    void context.close()
  }

  /**
   * Turns the first line into a request or response head
   * @param line without the line ending
   */
  protected abstract createMessage(line: string): HttpMessage

  /**
   * Turns raw first line bytes into a request or response head
   * @param bytes backing array
   * @param start first byte of the line
   * @param end index just past the line
   */
  protected createMessageFromBytes?(
    bytes: Uint8Array,
    start: number,
    end: number,
  ): HttpMessage

  /**
   * Whether the head rules a body out, like a 204
   * @param message head that has come in
   */
  protected abstract isContentAlwaysEmpty(message: HttpMessage): boolean

  /**
   * True once the connection belongs to another protocol
   * @param message head that has come in
   */
  protected abstract isSwitchingProtocols(message: HttpMessage): boolean

  /**
   * Whether CRLF endings are mandatory and obsolete folding is refused
   */
  protected isStrict(): boolean {
    return false
  }

  /**
   * Moves the state machine on, giving up for good after any error
   * @param context slot the head clock closes through
   * @param input bytes gathered so far
   * @param out heads and body chunks go here
   */
  protected decode(
    context: HandlerContext,
    input: ByteBuf,
    out: HttpObject[],
  ): void {
    if (this.state === 'bad') {
      input.skipBytes(input.readableBytes)
      return
    }

    this.paused = false
    try {
      while (input.isReadable()) {
        if (
          this.state === 'initial' &&
          this.blankLines === 0 &&
          this.createMessageFromBytes !== undefined
        ) {
          const parsed = this.parseHeadBytes(input, out)
          if (parsed === 1) {
            if (this.stoppedDecoding()) return
            continue
          }

          if (parsed === 0) {
            this.deadline?.start(context)
            this.markExhausted()
            return
          }
        }

        const before = input.readableBytes
        const state: DecoderState = this.state
        this.advance(context, input, out)
        if (
          this.stoppedDecoding() ||
          (input.readableBytes === before && this.state === state)
        ) {
          if (!this.stoppedDecoding()) this.markExhausted()
          break
        }
      }

      if (
        !this.stoppedDecoding() &&
        (this.state === 'chunkSize' ||
          this.state === 'chunkEnd' ||
          this.state === 'trailers')
      ) {
        this.deadline?.start(context)
      }
    } catch (error) {
      this.deadline?.cancel()
      this.state = 'bad'
      this.message = null
      this.scanned = 0
      this.pauseAfterMessage = false
      this.paused = false
      input.skipBytes(input.readableBytes)
      throw error
    }
  }

  /**
   * Whether the decoder stopped after an error, protocol switch or upgrade request
   */
  private stoppedDecoding(): boolean {
    return this.state === 'bad' || this.state === 'upgraded' || this.paused
  }

  /**
   * Finds the first LF byte within a bounded range, or -1
   * @param bytes backing array
   * @param start first index to inspect
   * @param bound index to stop before
   * @param limit readable end in bytes
   */
  private static findLf(
    bytes: Uint8Array,
    start: number,
    bound: number,
    limit: number,
  ): number {
    if (bytes.length - limit <= bound - start) {
      const found = bytes.indexOf(0x0a, start)
      return found !== -1 && found < bound ? found : -1
    }

    for (let index = start; index < bound; index++) {
      if (bytes[index] === 0x0a) return index
    }

    return -1
  }

  /**
   * Parses a head straight off raw bytes in one pass: 1 parsed, 0 incomplete, -1 use state machine
   * @param input bytes gathered so far
   * @param out heads and empty final chunks go here
   */
  private parseHeadBytes(input: ByteBuf, out: HttpObject[]): -1 | 0 | 1 {
    const bytes = input.array
    const base = input.arrayOffset
    const start = input.readerIndex
    const limit = input.writerIndex
    const absLimit = base + limit
    const maxLine = this.maxInitialLineLength
    const strict = this.isStrict()

    const lineBound = Math.min(limit, start + maxLine + 2)
    const absLineLf = HttpObjectDecoder.findLf(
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

    if (this.createMessageFromBytes === undefined) return -1

    const message = this.createMessageFromBytes(
      bytes,
      base + start,
      base + lineEnd,
    )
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

    while (cursor < limit) {
      const absStart = base + cursor
      const first = bytes[absStart] ?? 0
      if (first === 0x20 || first === 0x09) {
        if (strict) throw new DecoderError('Header is invalid')
        return -1
      }

      const budget = maxHeaders - headerSize
      const lineLimit = Math.min(limit, cursor + budget + 2)
      const absLf = HttpObjectDecoder.findLf(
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
        this.message = message
        this.headers = headers
        this.headerSize = headerSize
        this.headerCount = headerCount
        this.pendingName = null
        this.pendingValue = ''
        this.lengths = lengths
        this.codings = codings
        this.hosts = hosts
        this.hostValue = hostValue
        this.state = 'headers'
        this.scanned = 0
        return 0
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
        this.message = message
        this.headers = headers
        this.headerSize = headerSize
        this.headerCount = headerCount
        this.pendingName = null
        this.pendingValue = ''
        this.lengths = lengths
        this.codings = codings
        this.hosts = hosts
        this.hostValue = hostValue
        this.state = 'headers'
        this.scanned = 0
        this.endHeaderBlock(out)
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
            ? HttpObjectDecoder.bytes.latin1Slice(bytes, valueStart, valueEnd)
            : HttpObjectDecoder.bytes.utf8Slice(bytes, valueStart, valueEnd)
      const nameLength = colon - absStart
      const firstByte = bytes[absStart] ?? 0
      let name: string
      let key: string
      if (hasUpper) {
        switch (nameLength) {
          case 4:
            if (
              firstByte === 0x48 &&
              HttpObjectDecoder.matchesAscii(bytes, absStart + 1, 'ost')
            ) {
              name = 'Host'
              key = 'host'
            } else if (
              firstByte === 0x44 &&
              HttpObjectDecoder.matchesAscii(bytes, absStart + 1, 'ate')
            ) {
              name = 'Date'
              key = 'date'
            } else if (
              firstByte === 0x56 &&
              HttpObjectDecoder.matchesAscii(bytes, absStart + 1, 'ary')
            ) {
              name = 'Vary'
              key = 'vary'
            } else if (
              firstByte === 0x45 &&
              HttpObjectDecoder.matchesAscii(bytes, absStart + 1, 'Tag')
            ) {
              name = 'ETag'
              key = 'etag'
            } else {
              name = HttpObjectDecoder.bytes.latin1Slice(bytes, absStart, colon)
              key = name.toLowerCase()
            }

            break
          case 6:
            if (
              firstByte === 0x41 &&
              HttpObjectDecoder.matchesAscii(bytes, absStart + 1, 'ccept')
            ) {
              name = 'Accept'
              key = 'accept'
            } else if (
              firstByte === 0x43 &&
              HttpObjectDecoder.matchesAscii(bytes, absStart + 1, 'ookie')
            ) {
              name = 'Cookie'
              key = 'cookie'
            } else if (
              firstByte === 0x4f &&
              HttpObjectDecoder.matchesAscii(bytes, absStart + 1, 'rigin')
            ) {
              name = 'Origin'
              key = 'origin'
            } else if (
              firstByte === 0x53 &&
              HttpObjectDecoder.matchesAscii(bytes, absStart + 1, 'erver')
            ) {
              name = 'Server'
              key = 'server'
            } else {
              name = HttpObjectDecoder.bytes.latin1Slice(bytes, absStart, colon)
              key = name.toLowerCase()
            }

            break
          case 10:
            if (
              firstByte === 0x43 &&
              HttpObjectDecoder.matchesAscii(bytes, absStart + 1, 'onnection')
            ) {
              name = 'Connection'
              key = 'connection'
            } else if (
              firstByte === 0x55 &&
              HttpObjectDecoder.matchesAscii(bytes, absStart + 1, 'ser-Agent')
            ) {
              name = 'User-Agent'
              key = 'user-agent'
            } else {
              name = HttpObjectDecoder.bytes.latin1Slice(bytes, absStart, colon)
              key = name.toLowerCase()
            }

            break
          case 12:
            if (
              firstByte === 0x43 &&
              HttpObjectDecoder.matchesAscii(bytes, absStart + 1, 'ontent-Type')
            ) {
              name = 'Content-Type'
              key = 'content-type'
            } else {
              name = HttpObjectDecoder.bytes.latin1Slice(bytes, absStart, colon)
              key = name.toLowerCase()
            }

            break
          case 13:
            if (
              firstByte === 0x41 &&
              HttpObjectDecoder.matchesAscii(
                bytes,
                absStart + 1,
                'uthorization',
              )
            ) {
              name = 'Authorization'
              key = 'authorization'
            } else if (
              firstByte === 0x43 &&
              HttpObjectDecoder.matchesAscii(
                bytes,
                absStart + 1,
                'ache-Control',
              )
            ) {
              name = 'Cache-Control'
              key = 'cache-control'
            } else {
              name = HttpObjectDecoder.bytes.latin1Slice(bytes, absStart, colon)
              key = name.toLowerCase()
            }

            break
          case 14:
            if (
              firstByte === 0x43 &&
              HttpObjectDecoder.matchesAscii(
                bytes,
                absStart + 1,
                'ontent-Length',
              )
            ) {
              name = 'Content-Length'
              key = 'content-length'
            } else {
              name = HttpObjectDecoder.bytes.latin1Slice(bytes, absStart, colon)
              key = name.toLowerCase()
            }

            break
          case 15:
            if (
              firstByte === 0x41 &&
              HttpObjectDecoder.matchesAscii(
                bytes,
                absStart + 1,
                'ccept-Encoding',
              )
            ) {
              name = 'Accept-Encoding'
              key = 'accept-encoding'
            } else {
              name = HttpObjectDecoder.bytes.latin1Slice(bytes, absStart, colon)
              key = name.toLowerCase()
            }

            break
          case 16:
            if (
              firstByte === 0x43 &&
              HttpObjectDecoder.matchesAscii(
                bytes,
                absStart + 1,
                'ontent-Encoding',
              )
            ) {
              name = 'Content-Encoding'
              key = 'content-encoding'
            } else {
              name = HttpObjectDecoder.bytes.latin1Slice(bytes, absStart, colon)
              key = name.toLowerCase()
            }

            break
          case 17:
            if (
              firstByte === 0x54 &&
              HttpObjectDecoder.matchesAscii(
                bytes,
                absStart + 1,
                'ransfer-Encoding',
              )
            ) {
              name = 'Transfer-Encoding'
              key = 'transfer-encoding'
            } else {
              name = HttpObjectDecoder.bytes.latin1Slice(bytes, absStart, colon)
              key = name.toLowerCase()
            }

            break
          default:
            name = HttpObjectDecoder.bytes.latin1Slice(bytes, absStart, colon)
            key = name.toLowerCase()
        }
      } else {
        switch (nameLength) {
          case 4:
            if (
              firstByte === 0x68 &&
              HttpObjectDecoder.matchesAscii(bytes, absStart + 1, 'ost')
            ) {
              name = 'host'
            } else if (
              firstByte === 0x64 &&
              HttpObjectDecoder.matchesAscii(bytes, absStart + 1, 'ate')
            ) {
              name = 'date'
            } else if (
              firstByte === 0x76 &&
              HttpObjectDecoder.matchesAscii(bytes, absStart + 1, 'ary')
            ) {
              name = 'vary'
            } else if (
              firstByte === 0x65 &&
              HttpObjectDecoder.matchesAscii(bytes, absStart + 1, 'tag')
            ) {
              name = 'etag'
            } else {
              name = HttpObjectDecoder.bytes.latin1Slice(bytes, absStart, colon)
            }

            break
          case 6:
            if (
              firstByte === 0x61 &&
              HttpObjectDecoder.matchesAscii(bytes, absStart + 1, 'ccept')
            ) {
              name = 'accept'
            } else if (
              firstByte === 0x63 &&
              HttpObjectDecoder.matchesAscii(bytes, absStart + 1, 'ookie')
            ) {
              name = 'cookie'
            } else if (
              firstByte === 0x6f &&
              HttpObjectDecoder.matchesAscii(bytes, absStart + 1, 'rigin')
            ) {
              name = 'origin'
            } else if (
              firstByte === 0x73 &&
              HttpObjectDecoder.matchesAscii(bytes, absStart + 1, 'erver')
            ) {
              name = 'server'
            } else {
              name = HttpObjectDecoder.bytes.latin1Slice(bytes, absStart, colon)
            }

            break
          case 10:
            if (
              firstByte === 0x63 &&
              HttpObjectDecoder.matchesAscii(bytes, absStart + 1, 'onnection')
            ) {
              name = 'connection'
            } else if (
              firstByte === 0x75 &&
              HttpObjectDecoder.matchesAscii(bytes, absStart + 1, 'ser-agent')
            ) {
              name = 'user-agent'
            } else {
              name = HttpObjectDecoder.bytes.latin1Slice(bytes, absStart, colon)
            }

            break
          case 12:
            name =
              firstByte === 0x63 &&
              HttpObjectDecoder.matchesAscii(bytes, absStart + 1, 'ontent-type')
                ? 'content-type'
                : HttpObjectDecoder.bytes.latin1Slice(bytes, absStart, colon)
            break
          case 13:
            if (
              firstByte === 0x61 &&
              HttpObjectDecoder.matchesAscii(
                bytes,
                absStart + 1,
                'uthorization',
              )
            ) {
              name = 'authorization'
            } else if (
              firstByte === 0x63 &&
              HttpObjectDecoder.matchesAscii(
                bytes,
                absStart + 1,
                'ache-control',
              )
            ) {
              name = 'cache-control'
            } else {
              name = HttpObjectDecoder.bytes.latin1Slice(bytes, absStart, colon)
            }

            break
          case 14:
            name =
              firstByte === 0x63 &&
              HttpObjectDecoder.matchesAscii(
                bytes,
                absStart + 1,
                'ontent-length',
              )
                ? 'content-length'
                : HttpObjectDecoder.bytes.latin1Slice(bytes, absStart, colon)
            break
          case 15:
            name =
              firstByte === 0x61 &&
              HttpObjectDecoder.matchesAscii(
                bytes,
                absStart + 1,
                'ccept-encoding',
              )
                ? 'accept-encoding'
                : HttpObjectDecoder.bytes.latin1Slice(bytes, absStart, colon)
            break
          case 16:
            name =
              firstByte === 0x63 &&
              HttpObjectDecoder.matchesAscii(
                bytes,
                absStart + 1,
                'ontent-encoding',
              )
                ? 'content-encoding'
                : HttpObjectDecoder.bytes.latin1Slice(bytes, absStart, colon)
            break
          case 17:
            name =
              firstByte === 0x74 &&
              HttpObjectDecoder.matchesAscii(
                bytes,
                absStart + 1,
                'ransfer-encoding',
              )
                ? 'transfer-encoding'
                : HttpObjectDecoder.bytes.latin1Slice(bytes, absStart, colon)
            break
          default:
            name = HttpObjectDecoder.bytes.latin1Slice(bytes, absStart, colon)
        }

        key = name
      }

      headerCount += 1
      if (headerCount > maxCount) {
        throw new HttpDecoderError(
          'Too many headers',
          HttpResponseStatus.REQUEST_HEADER_FIELDS_TOO_LARGE,
        )
      }

      headers.appendParsed(key, name, value, ascii)
      if (key === 'host') {
        hosts += 1
        hostValue = value
      } else if (key === 'content-length') {
        lengths = lengths === null ? value : `${lengths},${value}`
      } else if (key === 'transfer-encoding') {
        codings = codings === null ? value : `${codings},${value}`
      }

      cursor = lf + 1
    }

    if (!strict) return -1

    input.readerIndex = cursor
    this.message = message
    this.headers = headers
    this.headerSize = headerSize
    this.headerCount = headerCount
    this.pendingName = null
    this.pendingValue = ''
    this.lengths = lengths
    this.codings = codings
    this.hosts = hosts
    this.hostValue = hostValue
    this.state = 'headers'
    this.scanned = 0
    return 0
  }

  /**
   * Checks whether raw bytes match an ASCII string starting at start
   * @param bytes backing array
   * @param start first byte to compare
   * @param text expected ASCII characters
   */
  protected static matchesAscii(
    bytes: Uint8Array,
    start: number,
    text: string,
  ): boolean {
    for (let index = 0; index < text.length; index++) {
      if (bytes[start + index] !== text.charCodeAt(index)) return false
    }

    return true
  }

  /**
   * Drains the leftovers, then ends the message or reports it cut short
   * @param context passed through to decode
   * @param input whatever arrived before the close
   * @param out heads and body chunks go here
   */
  protected override decodeLast(
    context: HandlerContext,
    input: ByteBuf,
    out: HttpObject[],
  ): void {
    const before = input.readableBytes

    this.decode(context, input, out)
    const stalled = input.readableBytes === before && out.length === 0
    if (input.isReadable() && !stalled) return

    const ending = this.ending()
    if (ending instanceof DecoderError) {
      input.skipBytes(input.readableBytes)
      throw ending
    }

    if (ending !== null) out.push(ending)
  }

  /**
   * Last chunk of a body that runs to the close, an error mid message, or null
   */
  private ending(): LastHttpContent | DecoderError | null {
    switch (this.state) {
      case 'untilClose':
        this.endMessage()
        return LastHttpContent.emptyLast
      case 'initial':
      case 'upgraded':
      case 'bad':
        return null
      default:
        this.state = 'bad'
        this.message = null
        return new DecoderError('Message is incomplete')
    }
  }

  /**
   * Picks the reader for the current state
   * @param context slot the head clock closes through
   * @param input bytes gathered so far
   * @param out heads and body chunks go here
   */
  private advance(
    context: HandlerContext,
    input: ByteBuf,
    out: HttpObject[],
  ): void {
    switch (this.state) {
      case 'initial':
        this.readInitialLine(context, input)
        return
      case 'headers':
      case 'trailers':
        this.readHeaderLine(context, input, out)
        return
      case 'fixed':
        this.readFixed(input, out)
        return
      case 'chunkSize':
        this.readChunkSize(context, input)
        return
      case 'chunkData':
        this.readChunkData(input, out)
        return
      case 'chunkEnd':
        this.readChunkEnd(context, input)
        return
      case 'untilClose':
        this.readUntilClose(input, out)
        return
      case 'upgraded':
      case 'bad':
        return
    }
  }

  /**
   * Reads the first line, skipping blank lines before it
   * @param context slot the head clock closes through
   * @param input bytes gathered so far
   */
  private readInitialLine(context: HandlerContext, input: ByteBuf): void {
    const line = this.readLine(
      input,
      this.maxInitialLineLength,
      'Line is too long',
      HttpResponseStatus.REQUEST_URI_TOO_LONG,
      this.isStrict(),
      'Request line is invalid',
    )
    if (line === null) {
      this.deadline?.start(context)
      return
    }

    if (line === '') {
      this.blankLines += 1
      if (this.blankLines > HttpObjectDecoder.maxBlankLines) {
        throw new DecoderError('Request line is invalid')
      }

      this.deadline?.start(context)
      return
    }

    this.blankLines = 0
    const message = this.createMessage(line)
    this.message = message
    this.begin(message.headers, 'headers')
    if (!input.isReadable()) this.deadline?.start(context)
  }

  /**
   * Waits for the blank line, then parses every header in the block at once
   * @param context slot the head clock closes through
   * @param input bytes gathered so far
   * @param out gets the head or the trailers
   */
  private readHeaderLine(
    context: HandlerContext,
    input: ByteBuf,
    out: HttpObject[],
  ): void {
    const limit = this.maxHeaderSize - this.headerSize
    const end = this.blockEnd(input, limit + 2)
    if (end === -1) {
      if (input.readableBytes > limit + 2) {
        throw new HttpDecoderError(
          'Header is too large',
          HttpResponseStatus.REQUEST_HEADER_FIELDS_TOO_LARGE,
        )
      }

      this.deadline?.start(context)
      return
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
    const strict = this.isStrict()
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
        this.commitHeader()
        this.endHeaderBlock(out)
        return
      }

      const line = HttpObjectDecoder.decodeLine(
        bytes,
        base + cursor,
        contentLength,
      )
      const first = bytes[base + cursor] ?? 0
      if (first === 0x20 || first === 0x09) {
        if (strict) throw new DecoderError('Header is invalid')
        this.foldHeader(line)
      } else {
        this.commitHeader()
        this.startHeader(line)
      }

      cursor = lineEnd + 1
    }
  }

  /**
   * Decodes one header line from raw bytes
   * @param bytes backing array
   * @param start byte offset
   * @param length byte count
   */
  private static decodeLine(
    bytes: Uint8Array,
    start: number,
    length: number,
  ): string {
    return HttpObjectDecoder.bytes.utf8Slice(bytes, start, start + length)
  }

  /**
   * Index right after the blank line, or -1 if it hasn't arrived
   * @param input bytes to scan, picking up at the last unfinished line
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
    if (name === null || HttpObjectDecoder.isFraming(name)) {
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
   */
  private startHeader(line: string): void {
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
    const maxCount =
      this.state === 'trailers' ? this.maxTrailerCount : this.maxHeaderCount
    if (this.headerCount > maxCount) {
      if (this.state === 'trailers') {
        throw new DecoderError('Too many trailers')
      }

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
   */
  private commitHeader(): void {
    const name = this.pendingName
    if (name === null) return
    const value = this.pendingValue

    this.headers.append(name, value)
    if (this.state === 'headers') this.noteFraming(name, value)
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
   * Emits the head or trailers and picks how to read the body
   * @param out where they go
   */
  private endHeaderBlock(out: HttpObject[]): void {
    if (this.state === 'trailers') {
      this.deadline?.stop()
      out.push(
        this.headers.size === 0
          ? LastHttpContent.emptyLast
          : new LastHttpContent(HttpContent.empty, this.headers),
      )
      this.endMessage()
      return
    }

    const message = this.message
    if (message === null) throw new DecoderError('Message is missing')

    this.deadline?.stop()

    const mode = this.bodyMode(message)
    if (message instanceof HttpRequest) {
      const validHost = message.version.keepAliveDefault
        ? this.hosts === 1
        : this.hosts <= 1
      if (
        !validHost ||
        (this.hosts === 1 &&
          (this.hostValue === null ||
            !HttpObjectDecoder.isValidHost(this.hostValue)))
      ) {
        throw new HttpDecoderError(
          'Host header is invalid',
          HttpResponseStatus.BAD_REQUEST,
        )
      }

      if (
        message.headers.hasConnection &&
        message.headers.hasToken('connection', 'upgrade') &&
        message.headers.has('upgrade')
      ) {
        this.pauseAfterMessage = true
      }
    }

    out.push(message)
    if (mode === 'fixed' && this.remaining > 0) {
      this.state = 'fixed'
    } else if (mode === 'chunked') {
      this.state = 'chunkSize'
    } else if (mode === 'close') {
      this.state = 'untilClose'
    } else {
      out.push(LastHttpContent.emptyLast)
      this.endMessage()
      if (this.isSwitchingProtocols(message)) this.state = 'upgraded'
    }
  }

  /**
   * Content-Length or Transfer-Encoding
   * @param name header name in any case
   */
  private static isFraming(name: string): boolean {
    const key = name.toLowerCase()

    return key === 'content-length' || key === 'transfer-encoding'
  }

  /**
   * Chunked beats Content-Length, and responses with neither run to the close
   * @param message head to look at
   */
  private bodyMode(message: HttpMessage): BodyMode {
    if (this.isContentAlwaysEmpty(message)) return 'none'

    const lengths = this.lengths
    const codings = this.codings
    if (codings !== null) {
      return this.codedMode(
        message,
        HttpObjectDecoder.readCodings(codings, message instanceof HttpRequest),
        lengths !== null,
      )
    }

    if (lengths !== null) {
      this.remaining = HttpObjectDecoder.readContentLength(lengths)
      return 'fixed'
    }

    return message instanceof HttpRequest ? 'none' : 'close'
  }

  /**
   * Picks the body mode for Transfer-Encoding
   * @param message head carrying Transfer-Encoding
   * @param chunked chunked is the final coding
   * @param sized also had a Content-Length
   */
  private codedMode(
    message: HttpMessage,
    chunked: boolean,
    sized: boolean,
  ): BodyMode {
    const request = message instanceof HttpRequest
    if (request && sized) {
      throw new DecoderError('Transfer encoding and content length conflict')
    }

    if (request && !(chunked && message.version.keepAliveDefault)) {
      throw new HttpDecoderError(
        'Transfer encoding is unsupported',
        HttpResponseStatus.NOT_IMPLEMENTED,
      )
    }

    if (!chunked) return 'close'
    if (!sized) return 'chunked'

    message.headers.remove('content-length')
    return 'chunked'
  }

  /**
   * Chunked is the final coding, and alone for requests
   * @param codings the header values joined by commas
   * @param request whether this is an inbound request
   */
  private static readCodings(codings: string, request: boolean): boolean {
    if (codings === 'chunked') return true

    const parts = codings.split(',')
    let first = -1
    for (let index = 0; index < parts.length; index++) {
      const coding = HttpHeaders.trim(parts[index] ?? '')
      if (!HttpHeaders.isValidName(coding)) {
        throw new DecoderError('Transfer encoding is invalid')
      }

      if (first === -1 && coding.toLowerCase() === 'chunked') first = index
    }

    if (request) return parts.length === 1 && first === 0
    return first === parts.length - 1
  }

  /**
   * Reads one agreed Content-Length
   * @param lengths the header values joined by commas
   */
  private static readContentLength(lengths: string): number {
    if (!lengths.includes(',')) {
      const digits = HttpHeaders.trim(lengths)
      if (!HttpObjectDecoder.isLength(digits, null)) {
        throw new DecoderError('Content length is invalid')
      }

      const length = Number(digits)
      if (!Number.isSafeInteger(length)) {
        throw new DecoderError('Content length is invalid')
      }

      return length
    }

    let first: string | null = null
    for (const part of lengths.split(',')) {
      const digits = HttpHeaders.trim(part)
      if (!HttpObjectDecoder.isLength(digits, first)) {
        throw new DecoderError('Content length is invalid')
      }

      first = digits
    }

    const length = Number(first)
    if (!Number.isSafeInteger(length)) {
      throw new DecoderError('Content length is invalid')
    }

    return length
  }

  /**
   * Digits matching the earlier length
   * @param digits one Content-Length member
   * @param first the earlier member, or null
   */
  private static isLength(digits: string, first: string | null): boolean {
    if (first !== null) return digits === first
    if (digits === '') return false

    for (let index = 0; index < digits.length; index++) {
      const code = digits.charCodeAt(index)
      if (code < 0x30 || code > 0x39) return false
    }

    return true
  }

  /**
   * Passes on what has arrived, ending with LastHttpContent once it's all in
   * @param input bytes gathered so far
   * @param out body chunks go here
   */
  private readFixed(input: ByteBuf, out: HttpObject[]): void {
    const size = Math.min(this.remaining, input.readableBytes)
    if (size === 0) return

    const content = input.readSlice(size)
    this.remaining -= size
    if (this.remaining > 0) {
      out.push(new HttpContent(content))
      return
    }

    out.push(new LastHttpContent(content))
    this.endMessage()
  }

  /**
   * Reads the hex size, dropping extensions, and moves on to trailers at zero
   * @param context slot the head clock closes through
   * @param input bytes gathered so far
   */
  private readChunkSize(context: HandlerContext, input: ByteBuf): void {
    const line = this.readLine(
      input,
      this.maxInitialLineLength,
      'Chunk size is invalid',
      null,
      true,
    )
    if (line === null) {
      this.deadline?.start(context)
      return
    }

    const semi = line.indexOf(';')
    let sizeEnd = semi === -1 ? line.length : semi
    if (semi !== -1) {
      while (sizeEnd > 0) {
        const tail = line.charCodeAt(sizeEnd - 1)
        if (tail !== 0x20 && tail !== 0x09) break
        sizeEnd -= 1
      }
    }

    if (sizeEnd === 0 || sizeEnd > 13) {
      throw new DecoderError('Chunk size is invalid')
    }

    let size = 0
    for (let index = 0; index < sizeEnd; index++) {
      const code = line.charCodeAt(index)
      let digit: number
      if (code >= 0x30 && code <= 0x39) {
        digit = code - 0x30
      } else if (code >= 0x61 && code <= 0x66) {
        digit = code - 0x57
      } else if (code >= 0x41 && code <= 0x46) {
        digit = code - 0x37
      } else {
        throw new DecoderError('Chunk size is invalid')
      }

      size = size * 16 + digit
    }

    if (semi !== -1 && !HttpObjectDecoder.isValidChunkExt(line, semi + 1)) {
      throw new DecoderError('Chunk size is invalid')
    }

    if (size === 0) {
      this.begin(new HttpHeaders(), 'trailers')
      return
    }

    this.deadline?.stop()
    this.remaining = size
    this.state = 'chunkData'
  }

  /**
   * Checks that a chunk extension has no CR, NUL or control characters
   * @param line chunk size line
   * @param start index right after the semicolon
   */
  private static isValidChunkExt(line: string, start: number): boolean {
    for (let index = start; index < line.length; index++) {
      const code = line.charCodeAt(index)
      if (code !== 0x09 && (code < 0x20 || code === 0x7f)) return false
    }

    return true
  }

  /**
   * Passes chunk bytes on in pieces
   * @param input bytes gathered so far
   * @param out body chunks go here
   */
  private readChunkData(input: ByteBuf, out: HttpObject[]): void {
    const size = Math.min(
      this.remaining,
      input.readableBytes,
      this.maxChunkSize,
    )
    if (size === 0) return

    out.push(new HttpContent(input.readSlice(size)))
    this.remaining -= size
    if (this.remaining === 0) this.state = 'chunkEnd'
  }

  /**
   * Expects an empty line straight after the chunk data
   * @param context slot the head clock closes through
   * @param input bytes gathered so far
   */
  private readChunkEnd(context: HandlerContext, input: ByteBuf): void {
    const line = this.readLine(input, 0, 'Chunk is invalid', null, true)
    if (line === null) {
      this.deadline?.start(context)
      return
    }

    if (line !== '') throw new DecoderError('Chunk is invalid')

    this.deadline?.stop()
    this.state = 'chunkSize'
  }

  /**
   * Passes on everything as it comes in
   * @param input bytes gathered so far
   * @param out body chunks go here
   */
  private readUntilClose(input: ByteBuf, out: HttpObject[]): void {
    if (!input.isReadable()) return

    out.push(new HttpContent(input.readSlice(input.readableBytes)))
  }

  /**
   * Resets the header state for a new block
   * @param headers block to fill in
   * @param state headers or trailers
   */
  private begin(headers: HttpHeaders, state: 'headers' | 'trailers'): void {
    this.headers = headers
    this.headerSize = 0
    this.headerCount = 0
    this.pendingName = null
    this.pendingValue = ''
    this.lengths = null
    this.codings = null
    this.hosts = 0
    this.hostValue = null
    this.state = state
  }

  /**
   * Builds the lookup table for RFC 3986 reg-name bytes
   */
  private static buildHostTable(): Uint8Array {
    const table = new Uint8Array(128)
    for (let code = 0x30; code <= 0x39; code++) table[code] = 1
    for (let code = 0x41; code <= 0x5a; code++) table[code] = 1
    for (let code = 0x61; code <= 0x7a; code++) table[code] = 1
    for (const symbol of "-._~!$&'()*+,;=") {
      table[symbol.charCodeAt(0)] = 1
    }

    return table
  }

  /**
   * Whether a Host header value matches RFC 9110 uri-host with optional port
   * @param value trimmed Host header value
   */
  private static isValidHost(value: string): boolean {
    if (value.length === 0) return false

    if (value.charCodeAt(0) === 0x5b) {
      const close = value.indexOf(']')
      if (close <= 1) return false
      if (!isIPv6(value.slice(1, close))) return false
      if (close === value.length - 1) return true
      if (value.charCodeAt(close + 1) !== 0x3a) return false

      return HttpObjectDecoder.isValidPort(value, close + 2)
    }

    const colon = value.indexOf(':')
    let hostEnd = value.length
    if (colon !== -1) {
      if (colon === 0 || !HttpObjectDecoder.isValidPort(value, colon + 1)) {
        return false
      }

      hostEnd = colon
    }

    const table = HttpObjectDecoder.hostTable
    for (let index = 0; index < hostEnd; index++) {
      const code = value.charCodeAt(index)
      if (code === 0x25) {
        if (
          index + 2 >= hostEnd ||
          !HttpObjectDecoder.isHexDigit(value.charCodeAt(index + 1)) ||
          !HttpObjectDecoder.isHexDigit(value.charCodeAt(index + 2))
        ) {
          return false
        }

        index += 2
        continue
      }

      if (code >= 128 || table[code] !== 1) return false
    }

    return true
  }

  /**
   * Whether a port substring is digits only within 0..65535
   * @param value full Host header value
   * @param start index right after the colon
   */
  private static isValidPort(value: string, start: number): boolean {
    const length = value.length - start
    if (length <= 0 || length > 5) return false

    let port = 0
    for (let index = start; index < value.length; index++) {
      const code = value.charCodeAt(index)
      if (code < 0x30 || code > 0x39) return false

      port = port * 10 + (code - 0x30)
    }

    return port <= 65_535
  }

  /**
   * Whether a character code is an ASCII hex digit
   * @param code UTF-16 code unit
   */
  private static isHexDigit(code: number): boolean {
    return (
      (code >= 0x30 && code <= 0x39) ||
      (code >= 0x41 && code <= 0x46) ||
      (code >= 0x61 && code <= 0x66)
    )
  }

  /**
   * Back to waiting for a first line, pausing after an upgrade request
   */
  private endMessage(): void {
    this.state = 'initial'
    this.message = null
    this.remaining = 0
    if (this.pauseAfterMessage) {
      this.pauseAfterMessage = false
      this.paused = true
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

  /**
   * Reads up to LF, dropping an optional CR, or null if the line isn't complete
   * @param input bytes gathered so far
   * @param limit line length cap, not counting the ending
   * @param error message for going over the cap
   * @param status reply for an overlong line, or null
   * @param strictCrLf whether a CR before LF is required
   * @param badEnding message for a missing CR
   */
  private readLine(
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
        throw HttpObjectDecoder.overlong(error, status)
      }

      return null
    }

    this.scanned = 0

    const length = end - input.readerIndex
    const carriage = length > 0 && input.getUint8(end - 1) === 0x0d
    if (strictCrLf && !carriage) throw new DecoderError(badEnding)

    const size = carriage ? length - 1 : length
    if (size > limit) throw HttpObjectDecoder.overlong(error, status)

    const line = input.readString(size)
    input.skipBytes(length - size + 1)
    return line
  }
}
