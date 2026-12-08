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
  protected readonly source: string | null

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
