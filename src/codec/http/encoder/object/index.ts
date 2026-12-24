import { ByteBuf } from '../../../../buffer/index.ts'
import type { HandlerContext } from '../../../../channel/context/index.ts'
import { MessageToByteEncoder } from '../../../encoder/index.ts'
import { EncoderError } from '../../../../error/index.ts'
import type { HttpHeaders } from '../../headers/index.ts'
import { HttpContent } from '../../message/content/index.ts'
import { FullHttpRequest } from '../../message/full/request/index.ts'
import { FullHttpResponse } from '../../message/full/response/index.ts'
import type { HttpMessage } from '../../message/head/index.ts'
import { LastHttpContent } from '../../message/last/index.ts'

/**
 * Whether a head has gone out and how its body is framed
 */
type EncoderState = 'initial' | 'plain' | 'chunked'

/**
 * Shared encoder for HTTP heads, body chunks and full messages
 * @class
 */
export abstract class HttpObjectEncoder<
  M extends HttpMessage,
> extends MessageToByteEncoder<M | HttpContent> {
  /**
   * Wire CRLF terminator for chunk frames
   */
  private static readonly crlf: Uint8Array = Uint8Array.of(0x0d, 0x0a)

  /**
   * Wire final empty chunk without trailers
   */
  private static readonly finalChunk: Uint8Array = Uint8Array.of(
    0x30,
    0x0d,
    0x0a,
    0x0d,
    0x0a,
  )

  /**
   * Whether a message is half written
   */
  private state: EncoderState

  /**
   * Head text worked out by measure, or null
   */
  private head: string | null

  /**
   * Pre-encoded initial line bytes worked out by measure, or null
   */
  private headBytes: Uint8Array | null

  /**
   * Wire byte length of headers worked out by measure
   */
  private headersLength: number

  /**
   * Starts out waiting for a head
   */
  public constructor() {
    super()

    this.state = 'initial'
    this.head = null
    this.headBytes = null
    this.headersLength = -1
  }

  /**
   * True between responses
   */
  public get idle(): boolean {
    return this.state === 'initial'
  }

  /**
   * Request or response head, depending on the subclass
   * @param message the outbound message
   */
  protected abstract acceptsMessage(message: unknown): message is M

  /**
   * First line of the message, without the CRLF
   * @param message head being written
   */
  protected abstract initialLine(message: M): string

  /**
   * Cached ASCII bytes for the first line and its CRLF, or null
   * @param message head being written
   */
  protected initialBytes?(message: M): Uint8Array | null

  /**
   * Takes body chunks plus whatever heads the subclass handles
   * @param message the outbound message
   */
  protected accepts(message: unknown): message is M | HttpContent {
    return this.acceptsMessage(message) || message instanceof HttpContent
  }

  /**
   * Stages the head and forwards a large plain body directly, falling back to encode otherwise
   * @param context where bytes go
   * @param message head, chunk or full message
   */
  protected override encodeTo(
    context: HandlerContext,
    message: M | HttpContent,
  ): void {
    const headBytes = this.headBytes
    const head = this.head
    const headersLength = this.headersLength
    this.headBytes = null
    this.head = null
    this.headersLength = -1

    if (message instanceof HttpContent) {
      this.encodeContentTo(context, message)
      return
    }

    if (
      context.writesToSocket &&
      this.state === 'initial' &&
      (message instanceof FullHttpResponse ||
        message instanceof FullHttpRequest) &&
      this.acceptsMessage(message) &&
      !message.isChunked() &&
      headersLength >= 0 &&
      (headBytes !== null || head !== null)
    ) {
      const lineLength =
        headBytes !== null ? headBytes.length : (head?.length ?? 0) + 2
      const headLength = lineLength + headersLength + 2
      const channel = context.channel
      const offset = channel.reserve(headLength)
      if (offset >= 0) {
        let taken = -1
        try {
          taken = HttpObjectEncoder.writeHeadInto(
            message,
            channel.stagingBuffer,
            offset,
            headBytes,
            head,
          )
        } finally {
          channel.commit(taken < 0 ? headLength : headLength - taken)
        }

        if (message.content.readableBytes > 0) context.write(message.content)
        return
      }
    }

    context.write(this.encode(context, message))
  }

  /**
   * Forwards plain or chunked content buffers without copying payload bytes
   * @param context where bytes go
   * @param message content chunk or last content chunk
   */
  private encodeContentTo(context: HandlerContext, message: HttpContent): void {
    if (this.state === 'initial') {
      throw new EncoderError('Content is unexpected')
    }

    const content = message.content
    const size = content.readableBytes
    const ending = message instanceof LastHttpContent

    if (this.state === 'plain') {
      if (size > 0) context.write(content)
      if (ending) this.state = 'initial'
      return
    }

    if (size > 0) {
      this.writeChunkHeader(context, size)
      context.write(content)
      this.writeStatic(context, HttpObjectEncoder.crlf)
    }

    if (ending) {
      const trailers = message.rawTrailers
      if (trailers !== null && trailers.size > 0) {
        const out = ByteBuf.allocate(trailers.size * 32 + 8)
        out.writeString('0\r\n')
        this.writeHeaders(out, trailers)
        context.write(out)
      } else {
        this.writeStatic(context, HttpObjectEncoder.finalChunk)
      }

      this.state = 'initial'
    }
  }

  /**
   * Stages a chunk size header directly onto the socket or writes a small buffer
   * @param context where bytes go
   * @param size chunk payload byte count
   */
  private writeChunkHeader(context: HandlerContext, size: number): void {
    const hex = size.toString(16)
    const total = hex.length + 2
    if (context.writesToSocket) {
      const channel = context.channel
      const offset = channel.reserve(total)
      if (offset >= 0) {
        const target = channel.stagingBuffer
        for (let index = 0; index < hex.length; index++) {
          target[offset + index] = hex.charCodeAt(index)
        }

        target[offset + hex.length] = 0x0d
        target[offset + hex.length + 1] = 0x0a
        channel.commit()
        return
      }
    }

    const out = ByteBuf.allocate(total)
    out.writeString(`${hex}\r\n`)
    context.write(out)
  }

  /**
   * Stages fixed wire bytes directly onto the socket or wraps them in a buffer
   * @param context where bytes go
   * @param bytes immutable ASCII wire bytes
   */
  private writeStatic(context: HandlerContext, bytes: Uint8Array): void {
    if (context.writesToSocket) {
      const channel = context.channel
      const offset = channel.reserve(bytes.length)
      if (offset >= 0) {
        ByteBuf.copyBytes(bytes, 0, channel.stagingBuffer, offset, bytes.length)
        channel.commit()
        return
      }
    }

    context.write(ByteBuf.wrap(bytes))
  }

  /**
   * Writes a head, a body chunk or a whole message, refusing a new head mid message
   * @param context unused here
   * @param message head, chunk or full message
   */
  protected encode(context: HandlerContext, message: M | HttpContent): ByteBuf {
    if (message instanceof HttpContent) {
      const bodySize = message.content.readableBytes
      const out = ByteBuf.allocate(
        this.state === 'chunked' ? bodySize + 64 : bodySize,
      )
      this.encodeContent(out, message.content, message)
      return out
    }

    if (this.state !== 'initial') {
      throw new EncoderError('Message is unfinished')
    }

    const line = this.initialLine(message)
    const serialized = message.headers.serialize()
    const chunked = message.isChunked()
    const full =
      message instanceof FullHttpResponse || message instanceof FullHttpRequest
    const bodySize = full ? message.content.readableBytes : 0
    const estimate =
      line.length + 2 + serialized.length + 2 + bodySize + (chunked ? 64 : 0)
    const out = ByteBuf.allocate(estimate)

    out.writeString(`${line}\r\n`)
    out.writeString(`${serialized}\r\n`)
    this.state = chunked ? 'chunked' : 'plain'
    if (full) {
      this.encodeContent(out, message.content, message)
    }

    return out
  }

  /**
   * Writes the body raw or as chunks, and trailers end the message
   * @param out buffer being written to
   * @param content body bytes to write
   * @param source where the bytes came from, used to find trailers
   */
  private encodeContent(
    out: ByteBuf,
    content: ByteBuf,
    source: HttpContent | FullHttpRequest | FullHttpResponse,
  ): void {
    const size = content.readableBytes
    const ending =
      source instanceof FullHttpResponse ||
      source instanceof FullHttpRequest ||
      source instanceof LastHttpContent
    if (this.state === 'initial') {
      throw new EncoderError('Content is unexpected')
    }

    if (this.state === 'plain') {
      if (size > 0) out.writeBytes(content, content.readerIndex, size)
    } else {
      if (size > 0) {
        out.writeString(`${size.toString(16)}\r\n`)
        out.writeBytes(content, content.readerIndex, size)
        out.writeString('\r\n')
      }

      if (ending) {
        out.writeString('0\r\n')
        const trailers = source.rawTrailers
        if (trailers !== null && trailers.size > 0) {
          this.writeHeaders(out, trailers)
        } else {
          out.writeString('\r\n')
        }
      }
    }

    if (ending) this.state = 'initial'
  }

  /**
   * Bytes a whole plain message takes in place, or -1 for anything else
   * @param message head, chunk or full message
   */
  protected override measure(message: M | HttpContent): number {
    this.head = null
    this.headBytes = null
    this.headersLength = -1
    if (this.state !== 'initial') return -1
    if (
      !(message instanceof FullHttpResponse) &&
      !(message instanceof FullHttpRequest)
    ) {
      return -1
    }

    if (!this.acceptsMessage(message) || message.isChunked()) return -1

    const headersLength = message.headers.measureWire()
    if (headersLength < 0) return -1

    const cached = this.initialBytes?.(message) ?? null
    if (cached !== null) {
      this.headBytes = cached
      this.headersLength = headersLength
      return cached.length + headersLength + 2 + message.content.readableBytes
    }

    const line = this.initialLine(message)
    if (!HttpObjectEncoder.isAscii(line)) return -1

    this.head = line
    this.headersLength = headersLength
    return line.length + 2 + headersLength + 2 + message.content.readableBytes
  }

  /**
   * Writes the measured head and the body in place
   * @param message the full message
   * @param target where it goes
   * @param offset where it starts
   */
  protected override encodeInto(
    message: M | HttpContent,
    target: Uint8Array,
    offset: number,
  ): number {
    const headBytes = this.headBytes
    const head = this.head
    const headersLength = this.headersLength
    this.headBytes = null
    this.head = null
    this.headersLength = -1
    if ((headBytes === null && head === null) || headersLength < 0) {
      throw new EncoderError('Message was not measured')
    }

    if (
      !(message instanceof FullHttpResponse) &&
      !(message instanceof FullHttpRequest)
    ) {
      throw new EncoderError('Message is not whole')
    }

    let cursor =
      offset +
      HttpObjectEncoder.writeHeadInto(message, target, offset, headBytes, head)

    const body = message.content
    const bodyLength = body.readableBytes
    if (bodyLength > 0) {
      ByteBuf.copyBytes(
        body.array,
        body.arrayOffset + body.readerIndex,
        target,
        cursor,
        bodyLength,
      )
      cursor += bodyLength
    }

    return cursor - offset
  }

  /**
   * Writes the start line, headers and blank line into a target buffer
   * @param message head being written
   * @param target buffer receiving the bytes
   * @param offset where to start
   * @param headBytes cached ASCII start line with CRLF, or null
   * @param head ASCII start line without CRLF, or null
   */
  private static writeHeadInto(
    message: HttpMessage,
    target: Uint8Array,
    offset: number,
    headBytes: Uint8Array | null,
    head: string | null,
  ): number {
    let cursor = offset
    if (headBytes !== null) {
      ByteBuf.copyBytes(headBytes, 0, target, cursor, headBytes.length)
      cursor += headBytes.length
    } else if (head !== null) {
      for (let index = 0; index < head.length; index++) {
        target[cursor++] = head.charCodeAt(index)
      }

      target[cursor++] = 0x0d
      target[cursor++] = 0x0a
    }

    cursor = message.headers.writeWire(target, cursor)
    target[cursor++] = 0x0d
    target[cursor++] = 0x0a
    return cursor - offset
  }

  /**
   * Whether every character fits in one byte of ASCII
   * @param text the text
   */
  private static isAscii(text: string): boolean {
    for (let index = 0; index < text.length; index++) {
      if (text.charCodeAt(index) > 0x7f) return false
    }

    return true
  }

  /**
   * Writes each header line and the blank line after them
   * @param out buffer being written to
   * @param headers headers or trailers
   */
  private writeHeaders(out: ByteBuf, headers: HttpHeaders): void {
    out.writeString(`${headers.serialize()}\r\n`)
  }
}
