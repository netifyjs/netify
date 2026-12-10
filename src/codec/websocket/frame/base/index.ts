import { ByteBuf } from '../../../../buffer/index.ts'

/**
 * Anything that can become a payload, strings go in as UTF-8
 */
export type FrameSource = ByteBuf | Uint8Array | string

/**
 * Base for every WebSocket frame type
 * @class
 */
export abstract class WebSocketFrame {
  /**
   * False on every fragment but the last
   */
  public readonly finalFragment: boolean

  /**
   * Text the frame was built from, or null
   */
  protected source: string | null

  /**
   * Precomputed UTF-8 byte length of source, or -1
   */
  private cachedByteLength: number

  /**
   * Payload bytes, or null
   */
  private buffer: ByteBuf | null

  /**
   * Stores the payload and FIN flag
   * @param content bytes or text
   * @param finalFragment the FIN bit
   */
  protected constructor(content: FrameSource, finalFragment: boolean) {
    this.finalFragment = finalFragment
    this.cachedByteLength = -1

    if (typeof content === 'string') {
      this.source = content
      this.buffer = null
    } else {
      this.source = null
      this.buffer =
        content.constructor === ByteBuf || content instanceof ByteBuf
          ? content
          : ByteBuf.wrap(content)
    }
  }

  /**
   * Cached UTF-8 byte length for text frames, or -1
   */
  public get textByteLength(): number {
    return this.cachedByteLength
  }

  /**
   * Whether the lazy ByteBuf payload has been created
   */
  public get hasContent(): boolean {
    return this.buffer !== null
  }

  /**
   * Backing string for an unmaterialised text frame, or null
   */
  public get rawText(): string | null {
    return this.buffer === null ? this.source : null
  }

  /**
   * Rebinds a text frame to new text and its measured UTF-8 byte length
   * @param text replacement text payload
   * @param byteLength UTF-8 byte length of text
   */
  protected resetText(text: string, byteLength: number): void {
    this.source = text
    this.buffer = null
    this.cachedByteLength = byteLength
  }

  /**
   * Payload bytes, never masked
   */
  public get content(): ByteBuf {
    this.buffer ??= ByteBuf.fromString(this.source ?? '')
    return this.buffer
  }

  /**
   * Four bit opcode for the frame header
   */
  public abstract get opcode(): number

  /**
   * Close, ping and pong, which can't be fragmented
   */
  public get isControl(): boolean {
    return this.opcode >= 0x8
  }
}
