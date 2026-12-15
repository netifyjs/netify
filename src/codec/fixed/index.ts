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
   * Single reusable pooled frame wrapper for direct delivery, or null
   */
  private spare: ByteBuf | null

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
    this.spare = null
  }

  /**
   * Slices off every whole frame that has arrived
   * @param context pipeline slot
   * @param input bytes gathered so far
   * @param out where finished frames go
   */
  protected decode(
    context: HandlerContext,
    input: ByteBuf,
    out: ByteBuf[],
  ): void {
    if (this.isPooled && this.isOutermost) {
      this.decodeDirect(context, input)
      return
    }

    while (input.isReadable(this.frameLength)) {
      out.push(this.takeFrame(input, this.frameLength))
    }

    this.markExhausted()
  }

  /**
   * Delivers every whole frame straight through one reused ByteBuf wrapper
   * @param context pipeline slot
   * @param input buffered bytes
   */
  private decodeDirect(context: HandlerContext, input: ByteBuf): void {
    const size = this.frameLength
    const bytes = input.array
    const arrayOffset = input.arrayOffset
    const limit = input.writerIndex
    const channel = context.channel
    const openBefore = channel.isOpen
    const version = this.cumulationVersion

    let at = input.readerIndex
    let frame = this.spare
    this.spare = null

    while (limit - at >= size) {
      const next = at + size
      input.setReaderIndexUnchecked(next)

      const slice = frame ?? this.createPooledFrame(size)
      frame = null
      slice.rebindSlice(bytes, arrayOffset + at, size)
      context.fireChannelRead(slice)
      if (slice.releaseInline()) frame = slice
      else this.detachTail(bytes)

      at = next
      if (openBefore && this.isClosed(channel)) {
        this.park(frame)
        this.dropPending()
        return
      }

      if (this.isRemoved || this.hasCumulationChanged(version)) {
        this.park(frame)
        return
      }

      if (at < limit && channel.isReadPaused && channel.isActive) {
        this.park(frame)
        return
      }
    }

    this.park(frame)
    this.markExhausted()
  }

  /**
   * Drops backing references and caches a released frame wrapper for later reads
   * @param frame released frame wrapper, or null
   */
  private park(frame: ByteBuf | null): void {
    if (frame === null) return

    frame.clearBacking()
    this.spare = frame
  }

  /**
   * Fixed byte size of every frame
   */
  protected override nextFrameLength(): number {
    return this.frameLength
  }

  /**
   * Puts the reader back at the start of a frame sliced from input
   * @param input the buffer
   * @param frame the frame
   */
  protected override rewind(input: ByteBuf, frame: ByteBuf): boolean {
    const start = frame.arrayOffset - input.arrayOffset
    if (frame.array !== input.array || start < 0) return false

    input.readerIndex = start
    return true
  }
}
