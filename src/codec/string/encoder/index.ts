import { ByteBuf } from '../../../buffer/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'
import { MessageToByteEncoder } from '../../encoder/index.ts'

/**
 * Writes strings out as UTF-8
 * @class
 */
export class StringEncoder extends MessageToByteEncoder<string> {
  /**
   * Longest string written in place, in UTF-16 units
   */
  public static readonly inPlace: number = 4096

  /**
   * Shared UTF-8 encoder
   */
  private static readonly utf8: TextEncoder = new TextEncoder()

  /**
   * Only strings are ours to encode
   * @param message the outbound message
   */
  protected accepts(message: unknown): message is string {
    return typeof message === 'string'
  }

  /**
   * UTF-8 encodes it into a fresh buffer
   * @param context unused here
   * @param message text to send
   */
  protected encode(context: HandlerContext, message: string): ByteBuf {
    return ByteBuf.fromString(message)
  }

  /**
   * Most bytes a short string can take, or -1 for a long one
   * @param message text to send
   */
  protected override measure(message: string): number {
    return message.length > StringEncoder.inPlace ? -1 : message.length * 3
  }

  /**
   * UTF-8 encodes it straight into the slab
   * @param message text to send
   * @param target where it goes
   * @param offset where it starts
   */
  protected override encodeInto(
    message: string,
    target: Uint8Array,
    offset: number,
  ): number {
    const room = target.subarray(offset, offset + message.length * 3)

    return StringEncoder.utf8.encodeInto(message, room).written
  }
}
