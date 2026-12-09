import { Buffer } from 'node:buffer'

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
   * UTF-8 byte length worked out by measure, or -1
   */
  private measured: number

  /**
   * Starts with no measured string
   */
  public constructor() {
    super()

    this.measured = -1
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
   * Exact UTF-8 byte length for a short string, or -1 for a long one
   * @param message text to send
   */
  protected override measure(message: string): number {
    this.measured = -1
    if (message.length > StringEncoder.inPlace) return -1

    const size = Buffer.byteLength(message, 'utf8')
    this.measured = size
    return size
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
    const size =
      this.measured >= 0 ? this.measured : Buffer.byteLength(message, 'utf8')
    this.measured = -1
    if (size === 0) return 0

    return StringEncoder.utf8Write.call(target, message, offset, size)
  }
}
