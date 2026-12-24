import { ByteBuf, type Endian } from '../../buffer/index.ts'
import type { Channel } from '../../channel/index.ts'
import type { HandlerContext } from '../../channel/context/index.ts'
import { StreamOutbound } from '../../channel/outbound/index.ts'
import { MessageToByteEncoder } from '../encoder/index.ts'
import { EncoderError } from '../../error/encoder/index.ts'
import type { LengthFieldLength } from '../length/width/index.ts'

/**
 * Settings for LengthFieldPrepender
 */
export type PrependerOptions = {
  /**
   * How many bytes the length takes up
   */
  readonly lengthFieldLength: LengthFieldLength

  /**
   * Added to the body length before it's written
   */
  readonly lengthAdjustment?: number

  /**
   * Counts the length field's own bytes in the length too
   */
  readonly lengthIncludesLengthFieldLength?: boolean

  /**
   * Big endian unless told otherwise
   */
  readonly endian?: Endian
}

/**
 * Puts a length prefix in front of each outbound buffer
 * @class
 */
export class LengthFieldPrepender extends MessageToByteEncoder<
  ByteBuf | Uint8Array
> {
  /**
   * Bodies this big are cheaper to send as a second write than to copy
   */
  public static readonly splitAt: number = StreamOutbound.stagingLimit

  /**
   * Width of the prefix in bytes
   */
  private readonly lengthFieldLength: LengthFieldLength

  /**
   * Endianness used for the prefix
   */
  private readonly endian: Endian

  /**
   * Added to the body size to get the length field
   */
  private readonly extra: number

  /**
   * Biggest length the field can hold
   */
  private readonly maxLength: number

  /**
   * Largest body copied alongside its prefix in one staging write
   */
  private readonly splitThreshold: number

  /**
   * Whether the prefix is a 4-byte big-endian integer
   */
  private readonly isBig4: boolean

  /**
   * Sets up a prepender for this field layout
   * @param options prefix width and adjustments
   */
  public constructor(options: PrependerOptions) {
    super()

    if (![1, 2, 3, 4, 8].includes(options.lengthFieldLength)) {
      throw new RangeError('Length field size is invalid')
    }

    const adjustment = options.lengthAdjustment ?? 0
    if (!Number.isInteger(adjustment)) {
      throw new RangeError('Length adjustment is invalid')
    }

    this.lengthFieldLength = options.lengthFieldLength
    this.endian = options.endian ?? 'big'
    const includesField = options.lengthIncludesLengthFieldLength ?? false
    this.extra = adjustment + (includesField ? this.lengthFieldLength : 0)
    this.maxLength = Math.min(
      2 ** (this.lengthFieldLength * 8) - 1,
      Number.MAX_SAFE_INTEGER,
    )
    this.splitThreshold = LengthFieldPrepender.splitAt - this.lengthFieldLength
    this.isBig4 = this.lengthFieldLength === 4 && this.endian === 'big'
  }

  /**
   * Reuses an existing matching length prefix in place, or falls back to encoding
   * @param context where bytes go
   * @param message outbound payload
   */
  public override write(context: HandlerContext, message: unknown): void {
    if (
      context.writesToSocket &&
      message instanceof ByteBuf &&
      message.sharesBacking &&
      this.borrowPrefixed(context.channel, message)
    ) {
      return
    }

    super.write(context, message)
  }

  /**
   * Takes ByteBufs and plain Uint8Arrays
   * @param message the outbound message
   */
  protected accepts(message: unknown): message is ByteBuf | Uint8Array {
    return message instanceof ByteBuf || message instanceof Uint8Array
  }

  /**
   * Room a small body takes with its field, or -1 for a large or impossible one
   * @param message the body
   */
  protected override measure(message: ByteBuf | Uint8Array): number {
    const size =
      message instanceof ByteBuf ? message.readableBytes : message.length
    const length = size + this.extra
    if (size > this.splitThreshold) return -1
    if (length < 0 || length > this.maxLength) return -1

    return this.lengthFieldLength + size
  }

  /**
   * Writes the field and the body in place
   * @param message the body
   * @param target where it goes
   * @param offset where it starts
   */
  protected override encodeInto(
    message: ByteBuf | Uint8Array,
    target: Uint8Array,
    offset: number,
  ): number {
    const field = this.lengthFieldLength
    const size =
      message instanceof ByteBuf ? message.readableBytes : message.length
    const length = size + this.extra

    this.writeField(target, offset, length)

    if (message instanceof ByteBuf) {
      ByteBuf.copyBytes(
        message.array,
        message.arrayOffset + message.readerIndex,
        target,
        offset + field,
        size,
      )
    } else {
      ByteBuf.copyBytes(message, 0, target, offset + field, size)
    }

    return field + size
  }

  /**
   * Writes a large body after its own field without copying it, small ones in one piece
   * @param context where bytes go
   * @param message the body
   */
  protected override encodeTo(
    context: HandlerContext,
    message: ByteBuf | Uint8Array,
  ): void {
    const size =
      message instanceof ByteBuf ? message.readableBytes : message.length
    if (size <= this.splitThreshold) {
      context.write(this.encode(context, message))
      return
    }

    const length = size + this.extra
    if (length < 0) throw new EncoderError('Length is negative')
    if (length > this.maxLength) throw new EncoderError('Length is too large')

    const field = this.lengthFieldLength
    if (context.writesToSocket) {
      const channel = context.channel
      const offset = channel.reserve(field)
      if (offset >= 0) {
        this.writeField(channel.stagingBuffer, offset, length)
        channel.commit()
        context.write(message)
        return
      }
    }

    const header = ByteBuf.allocate(field)
    this.writeLength(header, length)
    context.write(header)
    context.write(message)
  }

  /**
   * The field and the body in one buffer
   * @param _context unused
   * @param message the body
   */
  protected encode(
    _context: HandlerContext,
    message: ByteBuf | Uint8Array,
  ): ByteBuf {
    const size =
      message instanceof ByteBuf ? message.readableBytes : message.length
    const out = ByteBuf.allocate(this.lengthFieldLength + size)
    this.writeLength(out, this.lengthOf(size))

    if (message instanceof ByteBuf) {
      out.writeBytes(message, message.readerIndex, size)
    } else {
      out.writeBytes(message)
    }

    return out
  }

  /**
   * Queues a slice together with its already matching prefix bytes, false if they differ
   * @param channel connection receiving the write
   * @param message pooled slice of a read buffer
   */
  private borrowPrefixed(channel: Channel, message: ByteBuf): boolean {
    const field = this.lengthFieldLength
    const start = message.arrayOffset + message.readerIndex
    if (start < field) return false

    const size = message.readableBytes
    const length = size + this.extra
    if (length < 0 || length > this.maxLength) return false

    const bytes = message.array
    if (this.isBig4) {
      const existing =
        (((bytes[start - 4] ?? 0) << 24) |
          ((bytes[start - 3] ?? 0) << 16) |
          ((bytes[start - 2] ?? 0) << 8) |
          (bytes[start - 1] ?? 0)) >>>
        0
      if (existing !== length) return false
    } else if (field === 2 && this.endian === 'big') {
      const existing = ((bytes[start - 2] ?? 0) << 8) | (bytes[start - 1] ?? 0)
      if (existing !== length) return false
    } else {
      return false
    }

    channel.queueBorrowedRange(bytes, start - field, field + size)
    return true
  }

  /**
   * Writes the configured length prefix straight into a byte array
   * @param target where to write
   * @param offset where it starts
   * @param length adjusted length value
   */
  private writeField(target: Uint8Array, offset: number, length: number): void {
    const field = this.lengthFieldLength
    if (this.isBig4) {
      target[offset] = length >>> 24
      target[offset + 1] = (length >>> 16) & 0xff
      target[offset + 2] = (length >>> 8) & 0xff
      target[offset + 3] = length & 0xff
      return
    }

    if (field === 2 && this.endian === 'big') {
      target[offset] = length >>> 8
      target[offset + 1] = length & 0xff
      return
    }

    LengthFieldPrepender.putLength(target, offset, field, length, this.endian)
  }

  /**
   * Writes a length of any field size and byte order
   * @param target where to write
   * @param offset where it starts
   * @param field bytes in the field
   * @param length the value
   * @param endian byte order
   */
  private static putLength(
    target: Uint8Array,
    offset: number,
    field: number,
    length: number,
    endian: Endian,
  ): void {
    let rest = length
    for (let index = 0; index < field; index++) {
      const at = endian === 'big' ? offset + field - 1 - index : offset + index
      target[at] = rest % 256
      rest = Math.floor(rest / 256)
    }
  }

  /**
   * What the length field should say for this body
   * @param size bytes in the body
   */
  private lengthOf(size: number): number {
    return size + this.extra
  }

  /**
   * Writes the prefix, refusing lengths that won't fit the field
   * @param out buffer the prefix goes into
   * @param length value after adjustments
   */
  private writeLength(out: ByteBuf, length: number): void {
    if (length < 0) throw new EncoderError('Length is negative')
    if (length > this.maxLength) throw new EncoderError('Length is too large')

    switch (this.lengthFieldLength) {
      case 1:
        out.writeUint8(length)
        break
      case 2:
        out.writeUint16(length, this.endian)
        break
      case 3:
        out.writeUint24(length, this.endian)
        break
      case 4:
        out.writeUint32(length, this.endian)
        break
      case 8:
        out.writeUint64(BigInt(length), this.endian)
        break
    }
  }
}
