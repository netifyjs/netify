import { ByteBuf } from '../../../buffer/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'
import { MessageToMessageDecoder } from '../../message/decoder/index.ts'

/**
 * Turns each inbound buffer into a string
 * @class
 */
export class StringDecoder extends MessageToMessageDecoder<ByteBuf, string> {
  /**
   * Reused for non-UTF-8 encodings, or null
   */
  private readonly decoder: TextDecoder | null

  /**
   * Sets up a decoder for the given text encoding
   * @param encoding any label TextDecoder knows, UTF-8 by default
   */
  public constructor(
    encoding: ConstructorParameters<typeof TextDecoder>[0] = 'utf-8',
  ) {
    super()

    const label = encoding.toLowerCase()
    this.decoder =
      label === 'utf-8' || label === 'utf8'
        ? null
        : new TextDecoder(encoding, {
            /**
             * Keep a leading BOM
             */
            ignoreBOM: true,
          })
  }

  /**
   * Only ByteBufs get decoded
   * @param message the inbound message
   */
  protected accepts(message: unknown): message is ByteBuf {
    return message instanceof ByteBuf
  }

  /**
   * Decodes the whole buffer in one go
   * @param context unused here
   * @param message bytes to read as text
   * @param out gets exactly one string
   */
  protected decode(
    context: HandlerContext,
    message: ByteBuf,
    out: string[],
  ): void {
    out.push(
      this.decoder === null
        ? message.toString()
        : this.decoder.decode(message.toUint8Array()),
    )
  }
}
