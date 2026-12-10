import { ByteBuf } from '../../../buffer/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'
import { MessageToByteEncoder } from '../../encoder/index.ts'

/**
 * Writes UTF-8 into part of a byte array
 */
type Utf8Write = (
  this: Uint8Array,
  text: string,
  offset: number,
  length: number,
) => number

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
   * Native UTF-8 writer borrowed from Buffer
   */
  private static readonly utf8Write: Utf8Write = (
    Buffer.prototype as unknown as {
      /**
       * Encodes UTF-8 directly into any byte array
       */
      readonly utf8Write: Utf8Write
    }
  ).utf8Write

  /**
   * Sets up a UTF-8 string encoder
   */
  public constructor() {
    super()
  }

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
   * Upper UTF-8 byte bound for a short string, or -1 for a long or empty one
   * @param message text to send
   */
  protected override measure(message: string): number {
    if (message.length === 0 || message.length > StringEncoder.inPlace) {
      return -1
    }

    return message.length * 3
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
    return StringEncoder.utf8Write.call(
      target,
      message,
      offset,
      message.length * 3,
    )
  }
}
