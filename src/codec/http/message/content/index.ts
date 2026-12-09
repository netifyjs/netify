import { ByteBuf } from '../../../../buffer/index.ts'

/**
 * Anything that can become body bytes, strings go in as UTF-8
 */
export type ContentSource = ByteBuf | Uint8Array | string

/**
 * One chunk of an HTTP body
 * @class
 */
export class HttpContent {
  /**
   * Shared empty payload backing array
   */
  public static readonly empty: Uint8Array = new Uint8Array(0)

  /**
   * Bytes in this chunk
   */
  public readonly content: ByteBuf

  /**
   * Wraps bytes or text as a body chunk, empty by default
   * @param content bytes or text
   */
  public constructor(content: ContentSource = HttpContent.empty) {
    this.content = HttpContent.bufferOf(content)
  }

  /**
   * Turns bytes or text into a ByteBuf, wrapping rather than copying arrays
   * @param source what to convert
   */
  public static bufferOf(source: ContentSource): ByteBuf {
    if (source instanceof ByteBuf) return source
    if (typeof source === 'string') return ByteBuf.fromString(source)

    return ByteBuf.wrap(source)
  }
}
