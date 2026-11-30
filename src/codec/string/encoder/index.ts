import { ByteBuf } from '../../../buffer/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'
import { MessageToByteEncoder } from '../../encoder/index.ts'

/**
 * Writes strings out as UTF-8
 * @class
 */
export class StringEncoder extends MessageToByteEncoder<string> {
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
}
