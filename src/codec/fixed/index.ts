import type { HandlerContext } from '../../channel/context/index.ts'
import { ByteToMessageDecoder, type DecoderOptions } from '../decoder/index.ts'
import type { ByteBuf } from '../../buffer/index.ts'

/**
 * Chops the byte stream into frames of the same size
 * @class
 */
export class FixedLengthFrameDecoder extends ByteToMessageDecoder<ByteBuf> {
  /**
   * Bytes per frame
   */
  private readonly frameLength: number

  /**
   * Sets up a decoder for frames of this length
   * @param frameLength a positive whole number of bytes
   * @param options buffering and pooling
   */
  public constructor(frameLength: number, options: DecoderOptions = {}) {
    super(ByteToMessageDecoder.sized<DecoderOptions>(options, frameLength))

    if (!Number.isInteger(frameLength) || frameLength <= 0) {
      throw new RangeError('Frame length is invalid')
    }

    if (ByteToMessageDecoder.oversized(options, frameLength)) {
      throw new RangeError('Frame limit is above the buffer limit')
    }

    this.frameLength = frameLength
  }

  /**
   * Slices off one frame once enough bytes are in
   * @param context unused here
   * @param input bytes gathered so far
   * @param out where finished frames go
   */
  protected decode(
    context: HandlerContext,
    input: ByteBuf,
    out: ByteBuf[],
  ): void {
    if (input.isReadable(this.frameLength)) {
      out.push(this.takeFrame(input, this.frameLength))
    }
  }
}
