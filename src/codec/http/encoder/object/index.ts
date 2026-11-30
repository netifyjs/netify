import { ByteBuf } from '../../../../buffer/index.ts'
import type { HandlerContext } from '../../../../channel/context/index.ts'
import { MessageToByteEncoder } from '../../../encoder/index.ts'
import { EncoderError } from '../../../error/index.ts'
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
   * Tracks whether we're mid message
   */
  private state: EncoderState

  /**
   * Starts out waiting for a head
   */
  public constructor() {
    super()

    this.state = 'initial'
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
   * Takes body chunks plus whatever heads the subclass handles
   * @param message the outbound message
   */
  protected accepts(message: unknown): message is M | HttpContent {
    return message instanceof HttpContent || this.acceptsMessage(message)
  }

  /**
   * Writes a head, a body chunk or a whole message, refusing a new head mid message
   * @param context unused here
   * @param message head, chunk or full message
   */
  protected encode(context: HandlerContext, message: M | HttpContent): ByteBuf {
    const out = ByteBuf.allocate()

    if (message instanceof HttpContent) {
      this.encodeContent(out, message.content, message)
      return out
    }

    if (this.state !== 'initial')
      throw new EncoderError('Message is unfinished')

    out.writeString(`${this.initialLine(message)}\r\n`)
    this.writeHeaders(out, message.headers)
    this.state = message.isChunked() ? 'chunked' : 'plain'
    if (
      message instanceof FullHttpRequest ||
      message instanceof FullHttpResponse
    ) {
      this.encodeContent(out, message.content, message)
    }
    return out
  }

  /**
   * Writes the body raw or as chunks, ending the message when trailers come along
   * @param out buffer being written to
   * @param content body bytes to write
   * @param source where the bytes came from, used to find trailers
   */
  private encodeContent(
    out: ByteBuf,
    content: ByteBuf,
    source: HttpContent | FullHttpRequest | FullHttpResponse,
  ): void {
    const bytes = content.toUint8Array()
    const trailers = HttpObjectEncoder.trailersOf(source)
    if (this.state === 'initial')
      throw new EncoderError('Content is unexpected')

    if (this.state === 'plain') {
      out.writeBytes(bytes)
    } else {
      if (bytes.length > 0) {
        out.writeString(`${bytes.length.toString(16)}\r\n`)
        out.writeBytes(bytes)
        out.writeString('\r\n')
      }

      if (trailers !== null) {
        out.writeString('0\r\n')
        this.writeHeaders(out, trailers)
      }
    }

    if (trailers !== null) this.state = 'initial'
  }

  /**
   * Writes a whole message straight into the outbound buffer, false when it can't
   * @param context where the write is going
   * @param message the message
   */
  public stage(context: HandlerContext, message: unknown): boolean {
    if (this.state !== 'initial') return false
    if (!(
      message instanceof FullHttpRequest || message instanceof FullHttpResponse
    )) {
      return false
    }
    if (!this.acceptsMessage(message) || message.isChunked()) return false

    const head = `${this.initialLine(message)}\r\n${message.headers.serialize()}\r\n`
    if (!HttpObjectEncoder.isAscii(head)) return false

    const body = message.content
    const channel = context.channel
    const offset = channel.reserve(head.length + body.readableBytes)
    if (offset < 0) return false

    const target = channel.stagingBuffer
    for (let index = 0; index < head.length; index++) {
      target[offset + index] = head.charCodeAt(index)
    }

    ByteBuf.copyBytes(
      body.array,
      body.arrayOffset + body.readerIndex,
      target,
      offset + head.length,
      body.readableBytes,
    )
    channel.commitStaged()
    return true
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

  /**
   * Trailers if this ends the message, otherwise null
   * @param source chunk or full message
   */
  private static trailersOf(
    source: HttpContent | FullHttpRequest | FullHttpResponse,
  ): HttpHeaders | null {
    if (source instanceof LastHttpContent) return source.trailers
    if (source instanceof HttpContent) return null

    return source.trailers
  }
}
