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
   * Bytes left in a fixed body or the current chunk
   */
  private remaining: number

  /**
   * Readable bytes already searched for the end of a line
   */
  private scanned: number

  /**
   * Sets up a decoder with the given limits
   * @param options defaults are used for anything left out
   */
  public constructor(options: HttpDecoderOptions = {}) {
    super()

    const reason = this.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    this.maxInitialLineLength =
      options.maxInitialLineLength ??
      HttpObjectDecoder.defaultMaxInitialLineLength
    this.maxHeaderSize =
      options.maxHeaderSize ?? HttpObjectDecoder.defaultMaxHeaderSize
    this.maxChunkSize =
      options.maxChunkSize ?? HttpObjectDecoder.defaultMaxChunkSize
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
    this.pendingName = null
    this.pendingValue = ''
    this.lengths = null
    this.codings = null
    this.remaining = 0
    this.scanned = 0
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

    try {
      this.advance(context, input, out)
    } catch (error) {
      this.state = 'bad'
      this.message = null
      this.scanned = 0
      input.skipBytes(input.readableBytes)
      throw error
    }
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
        return new LastHttpContent()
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
        this.readChunkSize(input)
        return
      case 'chunkData':
        this.readChunkData(input, out)
        return
      case 'chunkEnd':
        this.readChunkEnd(input)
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
    )
    if (line === null) {
      this.deadline?.start(context)
      return
    }

    if (line === '') return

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
    const end = this.blockEnd(input)
    if (end === -1) {
      if (input.readableBytes > limit + 2) {
        throw new HttpDecoderError(
          'Header is too large',
          HttpResponseStatus.REQUEST_HEADER_FIELDS_TOO_LARGE,
        )
      }

      if (this.state === 'headers') this.deadline?.start(context)
      return
    }

    const size = end - input.readerIndex
    if (size > limit + 2) {
      throw new HttpDecoderError(
        'Header is too large',
        HttpResponseStatus.REQUEST_HEADER_FIELDS_TOO_LARGE,
      )
    }

    const lines = input.readString(size).split('\n')
    for (let index = 0; index < lines.length - 1; index++) {
      const raw = lines[index] ?? ''
      const line = raw.endsWith('\r') ? raw.slice(0, -1) : raw
      const lineBytes = Buffer.byteLength(line)
      if (lineBytes > this.maxHeaderSize - this.headerSize) {
        throw new HttpDecoderError(
          'Header is too large',
          HttpResponseStatus.REQUEST_HEADER_FIELDS_TOO_LARGE,
        )
      }

      this.headerSize += Buffer.byteLength(raw) + 1

      if (line === '') {
        this.commitHeader()
        this.endHeaderBlock(out)
        return
      }

      if (line.startsWith(' ') || line.startsWith('\t')) {
        this.foldHeader(line)
      } else {
        this.commitHeader()
        this.startHeader(line)
      }
    }
  }

  /**
   * Index right after the blank line, or -1 if it hasn't arrived
   * @param input bytes to scan, picking up at the last unfinished line
   */
  private blockEnd(input: ByteBuf): number {
    let start = input.readerIndex + this.scanned

    for (;;) {
      const newline = input.indexOf(0x0a, start)
      if (newline === -1) {
        this.scanned = start - input.readerIndex
        return -1
      }

      const length = newline - start
      if (length === 0 || (length === 1 && input.getUint8(start) === 0x0d)) {
        this.scanned = 0
        return newline + 1
      }

      start = newline + 1
    }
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
   * Keeps the body framing headers
   * @param name header name as sent
   * @param value header value
   */
  private noteFraming(name: string, value: string): void {
    const size = name.length
    if (size !== 14 && size !== 17) return

    const key = name.toLowerCase()
    if (key === 'content-length') {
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
      out.push(new LastHttpContent(new Uint8Array(0), this.headers))
      this.endMessage()
      return
    }

    const message = this.message
    if (message === null) throw new DecoderError('Message is missing')

    this.deadline?.stop()

    const mode = this.bodyMode(message)
    out.push(message)
    if (mode === 'fixed' && this.remaining > 0) {
      this.state = 'fixed'
    } else if (mode === 'chunked') {
      this.state = 'chunkSize'
    } else if (mode === 'close') {
      this.state = 'untilClose'
    } else {
      out.push(new LastHttpContent())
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
      return HttpObjectDecoder.codedMode(
        message,
        HttpObjectDecoder.readCodings(codings),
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
  private static codedMode(
    message: HttpMessage,
    chunked: boolean,
    sized: boolean,
  ): BodyMode {
    const request = message instanceof HttpRequest
    if (request && !(chunked && message.version.keepAliveDefault)) {
      throw new HttpDecoderError(
        'Transfer encoding is unsupported',
        HttpResponseStatus.NOT_IMPLEMENTED,
      )
    }

    if (!chunked) return 'close'
    if (!sized) return 'chunked'

    message.headers.remove('content-length')
    if (request && !message.headers.hasToken('connection', 'close')) {
      message.headers.add('Connection', 'close')
    }

    return 'chunked'
  }

  /**
   * Chunked is the final coding
   * @param codings the header values joined by commas
   */
  private static readCodings(codings: string): boolean {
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

    return first === parts.length - 1
  }

  /**
   * Reads one agreed Content-Length
   * @param lengths the header values joined by commas
   */
  private static readContentLength(lengths: string): number {
    let first: string | null = null
    for (const part of lengths.includes(',') ? lengths.split(',') : [lengths]) {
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
   * @param input bytes gathered so far
   */
  private readChunkSize(input: ByteBuf): void {
    const line = this.readLine(
      input,
      this.maxInitialLineLength,
      'Chunk size is invalid',
    )
    if (line === null) return

    const text = HttpHeaders.trim(line.split(';')[0] ?? '')
    if (!/^[0-9a-fA-F]{1,13}$/.test(text)) {
      throw new DecoderError('Chunk size is invalid')
    }

    const size = Number.parseInt(text, 16)

    if (size === 0) {
      this.begin(new HttpHeaders(), 'trailers')
      return
    }

    this.remaining = size
    this.state = 'chunkData'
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
   * @param input bytes gathered so far
   */
  private readChunkEnd(input: ByteBuf): void {
    const line = this.readLine(input, 0, 'Chunk is invalid')
    if (line === null) return
    if (line !== '') throw new DecoderError('Chunk is invalid')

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
    this.pendingName = null
    this.pendingValue = ''
    this.lengths = null
    this.codings = null
    this.state = state
  }

  /**
   * Back to waiting for a first line
   */
  private endMessage(): void {
    this.state = 'initial'
    this.message = null
    this.remaining = 0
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
   */
  private readLine(
    input: ByteBuf,
    limit: number,
    error: string,
    status: HttpResponseStatus | null = null,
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
    const size = carriage ? length - 1 : length
    if (size > limit) throw HttpObjectDecoder.overlong(error, status)

    const line = input.readString(size)
    input.skipBytes(length - size + 1)
    return line
  }
}
