import type { ByteBuf } from '../../../../../buffer/index.ts'
import type { HandlerContext } from '../../../../../channel/context/index.ts'
import { RuntimeBytesHelper } from '../../../../../runtime/bytes/index.ts'
import type { RuntimeBytes } from '../../../../../runtime/types/index.ts'
import { ByteToMessageDecoder } from '../../../../decoder/index.ts'
import { DecoderError } from '../../../../error/index.ts'
import { HttpHeaders } from '../../../headers/index.ts'
import { HttpContent } from '../../../message/content/index.ts'
import type { HttpMessage } from '../../../message/head/index.ts'
import type { HttpObject } from '../../../message/index.ts'
import { LastHttpContent } from '../../../message/last/index.ts'
import { HttpRequest } from '../../../message/request/index.ts'
import { HttpResponseStatus } from '../../../status/index.ts'
import { HeadDeadline } from '../../deadline/index.ts'
import { HttpDecoderError } from '../../error/index.ts'
import { HttpChunkDecoder } from '../chunk/index.ts'
import { HttpFraming } from '../framing/index.ts'
import { HttpHeadBytes } from '../head/index.ts'
import { HttpHeaderBlock } from '../headers/index.ts'
import { HttpHeaderNames } from '../names/index.ts'
import type { HttpDecoderOptions } from '../options/index.ts'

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
   * 240 bytes a second
   */
  public static readonly defaultMinBodyRate: number = 240

  /**
   * Runtime byte helpers cached for HTTP line and header decoding
   */
  protected static readonly bytes: RuntimeBytes = RuntimeBytesHelper.shared

  /**
   * Most leading blank lines allowed before a request or status line
   */
  private static readonly maxBlankLines: number = 4

  /**
   * Cap on the request or status line
   */
  private readonly maxInitialLineLength: number

  /**
   * Fixed, chunked and close-delimited body reader
   */
  private readonly chunk: HttpChunkDecoder

  /**
   * Clock on a message that's still arriving, or null
   */
  private readonly deadline: HeadDeadline | null

  /**
   * Zero-copy direct byte head parser
   */
  private readonly head: HttpHeadBytes

  /**
   * Header and trailer block reader
   */
  private readonly block: HttpHeaderBlock

  /**
   * Current state, bad once something has gone wrong
   */
  private state: DecoderState

  /**
   * Head of the message in progress, or null
   */
  private message: HttpMessage | null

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
    super({
      /**
       * HTTP bodies carry their own slices and do not use the frame pool
       */
      pooled: false,
    })

    const reason = this.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    const maxInitialLineLength =
      options.maxInitialLineLength ??
      HttpObjectDecoder.defaultMaxInitialLineLength
    const maxHeaderSize =
      options.maxHeaderSize ?? HttpObjectDecoder.defaultMaxHeaderSize
    const maxHeaderCount =
      options.maxHeaderCount ?? HttpObjectDecoder.defaultMaxHeaderCount
    const maxTrailerCount =
      options.maxTrailerCount ?? HttpObjectDecoder.defaultMaxTrailerCount

    this.maxInitialLineLength = maxInitialLineLength
    this.chunk = new HttpChunkDecoder(
      maxInitialLineLength,
      options.maxChunkSize ?? HttpObjectDecoder.defaultMaxChunkSize,
    )
    this.deadline =
      options.headerTimeout === undefined || options.headerTimeout === 0
        ? null
        : new HeadDeadline(
            options.headerTimeout,
            (context: HandlerContext): void => {
              this.expire(context)
            },
            options.minBodyRate ?? HttpObjectDecoder.defaultMinBodyRate,
          )
    this.head = new HttpHeadBytes(
      maxInitialLineLength,
      maxHeaderSize,
      maxHeaderCount,
    )
    this.block = new HttpHeaderBlock(
      maxHeaderSize,
      maxHeaderCount,
      maxTrailerCount,
    )
    this.state = 'initial'
    this.message = null
    this.blankLines = 0
    this.pauseAfterMessage = false
    this.paused = false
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
    return HttpHeaderNames.shared.matchesAscii(bytes, start, text)
  }

  /**
   * Starts the request deadline on activation and passes the event on
   * @param context where activation goes
   */
  public override channelActive(context: HandlerContext): void {
    this.deadline?.start(context)
    context.fireChannelActive()
  }

  /**
   * Builds a message head straight off raw start-line bytes
   * @param bytes backing array
   * @param start first byte of the line
   * @param end index just past the line
   */
  public parseStartLine(
    bytes: Uint8Array,
    start: number,
    end: number,
  ): HttpMessage {
    if (this.createMessageFromBytes === undefined) {
      throw new DecoderError('Message builder is missing')
    }

    return this.createMessageFromBytes(bytes, start, end)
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
    let fastCompleted = false
    try {
      while (input.isReadable()) {
        if (
          this.state === 'initial' &&
          this.blankLines === 0 &&
          this.createMessageFromBytes !== undefined
        ) {
          const parsed = this.head.parse(
            input,
            this.isStrict(),
            this,
            this.block,
            out,
          )
          if (parsed === 3) {
            fastCompleted = true
            continue
          }

          if (parsed === 1) {
            this.message = this.head.takeMessage()
            this.state = 'headers'
            this.endHeaderBlock(out)
            if (this.stoppedDecoding()) return
            continue
          }

          if (parsed === 2) {
            this.message = this.head.takeMessage()
            this.state = 'headers'
            this.deadline?.start(context)
            this.markExhausted()
            return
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

      if (this.state === 'initial') {
        if (fastCompleted) this.deadline?.stop()
      } else if (
        !this.stoppedDecoding() &&
        (this.state === 'fixed' ||
          this.state === 'chunkSize' ||
          this.state === 'chunkData' ||
          this.state === 'chunkEnd' ||
          this.state === 'trailers')
      ) {
        this.deadline?.startBody(context)
      }
    } catch (error) {
      this.deadline?.cancel()
      this.state = 'bad'
      this.message = null
      this.block.resetScanned()
      this.pauseAfterMessage = false
      this.paused = false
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
   * Checks whether an optional positive integer limit is invalid
   * @param limit caller value, or undefined
   */
  private static isInvalidLimit(limit: number | undefined): boolean {
    return limit !== undefined && (!Number.isInteger(limit) || limit <= 0)
  }

  /**
   * Validates limits and header timeout
   * @param options what the caller passed in
   */
  private refusal(options: HttpDecoderOptions): string | null {
    if (
      HttpObjectDecoder.isInvalidLimit(options.maxInitialLineLength) ||
      HttpObjectDecoder.isInvalidLimit(options.maxHeaderSize) ||
      HttpObjectDecoder.isInvalidLimit(options.maxChunkSize) ||
      HttpObjectDecoder.isInvalidLimit(options.maxHeaderCount) ||
      HttpObjectDecoder.isInvalidLimit(options.maxTrailerCount)
    ) {
      return 'Limit is invalid'
    }

    const rate = options.minBodyRate ?? 0
    if (!Number.isFinite(rate) || rate < 0) return 'Limit is invalid'

    const timeout = options.headerTimeout ?? 0
    if (!(timeout >= 0 && timeout <= HeadDeadline.longest)) {
      return 'Timeout is invalid'
    }

    return null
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
   * Whether the decoder stopped after an error, protocol switch or upgrade request
   */
  private stoppedDecoding(): boolean {
    return this.state === 'bad' || this.state === 'upgraded' || this.paused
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
        if (this.chunk.readFixed(input, out)) this.endMessage()
        return
      case 'chunkSize':
        this.readChunkSize(input)
        return
      case 'chunkData':
        if (this.chunk.readChunkData(input, out)) this.state = 'chunkEnd'
        return
      case 'chunkEnd':
        this.readChunkEnd(input)
        return
      case 'untilClose':
        this.chunk.readUntilClose(input, out)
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
    const line = this.block.readLine(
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
   * Reads a header or trailer block and finalises it once complete
   * @param context slot the head clock closes through
   * @param input bytes gathered so far
   * @param out gets the head or the trailers
   */
  private readHeaderLine(
    context: HandlerContext,
    input: ByteBuf,
    out: HttpObject[],
  ): void {
    const complete = this.block.readBlock(
      input,
      this.isStrict(),
      this.state === 'trailers',
    )
    if (!complete) {
      if (this.state === 'headers') this.deadline?.start(context)
      return
    }

    this.endHeaderBlock(out)
  }

  /**
   * Emits the head or trailers and picks how to read the body
   * @param out where they go
   */
  private endHeaderBlock(out: HttpObject[]): void {
    if (this.state === 'trailers') {
      const trailers = this.block.currentHeaders
      out.push(
        trailers.size === 0
          ? LastHttpContent.emptyLast
          : new LastHttpContent(HttpContent.empty, trailers),
      )
      this.endMessage()
      return
    }

    const message = this.message
    if (message === null) throw new DecoderError('Message is missing')

    const mode = this.bodyMode(message)
    if (message instanceof HttpRequest) {
      HttpFraming.shared.validateHost(
        message,
        this.block.hostCount,
        this.block.lastHost,
      )

      if (
        message.headers.hasConnection &&
        message.headers.hasToken('connection', 'upgrade') &&
        message.headers.has('upgrade')
      ) {
        this.pauseAfterMessage = true
      }
    }

    out.push(message)
    if (mode === 'fixed') {
      this.deadline?.stop()
      this.state = 'fixed'
    } else if (mode === 'chunked') {
      this.deadline?.stop()
      this.state = 'chunkSize'
    } else if (mode === 'close') {
      this.deadline?.stop()
      this.state = 'untilClose'
    } else {
      out.push(LastHttpContent.emptyLast)
      this.endMessage()
      if (this.isSwitchingProtocols(message)) this.state = 'upgraded'
    }
  }

  /**
   * Chunked beats Content-Length, and responses with neither run to the close
   * @param message head to look at
   */
  private bodyMode(message: HttpMessage): BodyMode {
    if (this.isContentAlwaysEmpty(message)) return 'none'

    const lengths = this.block.contentLengths
    const codings = this.block.transferCodings
    if (codings !== null) {
      return HttpFraming.shared.codedMode(
        message,
        HttpFraming.shared.readCodings(codings, message instanceof HttpRequest),
        lengths !== null,
      )
    }

    if (lengths !== null) {
      const length = HttpFraming.shared.readContentLength(lengths)
      this.chunk.setRemaining(length)
      return length > 0 ? 'fixed' : 'none'
    }

    return message instanceof HttpRequest ? 'none' : 'close'
  }

  /**
   * Reads the hex size, dropping extensions, and moves on to trailers at zero
   * @param input bytes gathered so far
   */
  private readChunkSize(input: ByteBuf): void {
    const next = this.chunk.readChunkSize(input, this.block)
    if (next === 'pending') return

    if (next === 'trailers') {
      this.begin(new HttpHeaders(), 'trailers')
      return
    }

    this.state = 'chunkData'
  }

  /**
   * Expects an empty line straight after the chunk data
   * @param input bytes gathered so far
   */
  private readChunkEnd(input: ByteBuf): void {
    if (this.chunk.readChunkEnd(input, this.block)) this.state = 'chunkSize'
  }

  /**
   * Resets the header state for a new block
   * @param headers block to fill in
   * @param state headers or trailers
   */
  private begin(headers: HttpHeaders, state: 'headers' | 'trailers'): void {
    this.block.begin(headers)
    this.state = state
  }

  /**
   * Back to waiting for a first line, pausing after an upgrade request
   */
  private endMessage(): void {
    this.deadline?.stop()
    this.state = 'initial'
    this.message = null
    this.chunk.reset()
    if (this.pauseAfterMessage) {
      this.pauseAfterMessage = false
      this.paused = true
    }
  }
}
