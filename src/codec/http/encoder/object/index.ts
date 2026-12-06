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
   * Whether a message is half written
   */
  private state: EncoderState

  /**
   * Head text worked out by measure, or null
   */
  private head: string | null

  /**
   * Starts out waiting for a head
   */
  public constructor() {
    super()

    this.state = 'initial'
    this.head = null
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
   * Bytes a whole plain message takes in place, or -1 for anything else
   * @param message head, chunk or full message
   */
  protected override measure(message: M | HttpContent): number {
    this.head = null
    if (this.state !== 'initial') return -1
    if (
      !(message instanceof FullHttpRequest) &&
      !(message instanceof FullHttpResponse)
    ) {
      return -1
    }

    if (!this.acceptsMessage(message) || message.isChunked()) return -1

    const head = `${this.initialLine(message)}\r\n${message.headers.serialize()}\r\n`
    if (!HttpObjectEncoder.isAscii(head)) return -1

    this.head = head
    return head.length + message.content.readableBytes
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
    const head = this.head
    this.head = null
    if (head === null) throw new EncoderError('Message was not measured')
    if (
      !(message instanceof FullHttpRequest) &&
      !(message instanceof FullHttpResponse)
    ) {
      throw new EncoderError('Message is not whole')
    }

    for (let index = 0; index < head.length; index++) {
      target[offset + index] = head.charCodeAt(index)
    }

    const body = message.content
    ByteBuf.copyBytes(
      body.array,
      body.arrayOffset + body.readerIndex,
      target,
      offset + head.length,
      body.readableBytes,
    )
    return head.length + body.readableBytes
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
