import { ByteBuf, type Endian } from '../../buffer/index.ts'
import type { HandlerContext } from '../../channel/context/index.ts'
import { resolved } from '../../channel/resolved/index.ts'
import { MessageToByteEncoder } from '../encoder/index.ts'
import { EncoderError } from '../error/index.ts'
import type { LengthFieldLength } from '../length/index.ts'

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
  public static readonly splitAt: number = 1024

  /**
   * Width of the prefix in bytes
   */
  private readonly lengthFieldLength: LengthFieldLength

  /**
   * Added to the body length
   */
  private readonly lengthAdjustment: number

  /**
   * Adds the prefix width to the length when set
   */
  private readonly includesField: boolean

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
   * Sets up a prepender for this field layout
   * @param options prefix width and adjustments
   */
  public constructor(options: PrependerOptions) {
    super()

    if (![1, 2, 3, 4, 8].includes(options.lengthFieldLength)) {
      throw new RangeError('Length field size is invalid')
    }

    this.lengthFieldLength = options.lengthFieldLength
    this.lengthAdjustment = options.lengthAdjustment ?? 0
    this.includesField = options.lengthIncludesLengthFieldLength ?? false
    this.endian = options.endian ?? 'big'
    this.extra =
      this.lengthAdjustment + (this.includesField ? this.lengthFieldLength : 0)
    this.maxLength = Math.min(
      2 ** (this.lengthFieldLength * 8) - 1,
      Number.MAX_SAFE_INTEGER,
    )
  }

  /**
   * Takes ByteBufs and plain Uint8Arrays
   * @param message the outbound message
   */
  protected accepts(message: unknown): message is ByteBuf | Uint8Array {
    return message instanceof ByteBuf || message instanceof Uint8Array
  }

  /**
   * Big bodies go out as two writes so they're never copied here, small ones get one buffer
   * @param context where bytes go
   * @param message whatever is being written
   */
  public override write(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    if (!this.accepts(message)) return context.write(message)

    const size =
      message instanceof ByteBuf ? message.readableBytes : message.length
    if (size < LengthFieldPrepender.splitAt) {
      if (context.pipeline.syncing && context.writesToSocket) {
        const staged = this.stage(context, message, size)
        if (staged !== null) return staged
      }

      return super.write(context, message)
    }

    const body = message instanceof ByteBuf ? message.toUint8Array() : message
    const header = ByteBuf.allocate(this.lengthFieldLength)
    try {
      this.writeLength(header, this.lengthOf(size))
    } catch (error) {
      return Promise.reject(
        error instanceof EncoderError
          ? error
          : new EncoderError('Encoding failed', { cause: error }),
      )
    }

    void context.write(header)
    return context.write(body)
  }

  /**
   * Stages small writes straight into the outbound buffer, false for the rest
   * @param context where bytes go
   * @param message whatever is being written
   */
  public override writeSync(
    context: HandlerContext,
    message: unknown,
  ): boolean {
    if (!this.accepts(message) || !context.writesToSocket) return false

    const size =
      message instanceof ByteBuf ? message.readableBytes : message.length
    return (
      size < LengthFieldPrepender.splitAt &&
      this.stage(context, message, size) !== null
    )
  }

  /**
   * Builds a new buffer with the prefix followed by the body
   * @param context unused here
   * @param message the body to wrap
   */
  protected encode(
    context: HandlerContext,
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
   * Writes the prefix and body straight into the outbound buffer, or null when it can't
   * @param context where the write is going
   * @param message the body
   * @param size bytes in the body
   */
  private stage(
    context: HandlerContext,
    message: ByteBuf | Uint8Array,
    size: number,
  ): Promise<void> | null {
    const length = size + this.extra
    if (length < 0 || length > this.maxLength) return null

    const channel = context.channel
    const field = this.lengthFieldLength
    const offset = channel.reserve(field + size)
    if (offset < 0) return null

    const target = channel.stagingBuffer
    if (field === 4 && this.endian === 'big') {
      target[offset] = length >>> 24
      target[offset + 1] = (length >>> 16) & 0xff
      target[offset + 2] = (length >>> 8) & 0xff
      target[offset + 3] = length & 0xff
    } else if (field === 2 && this.endian === 'big') {
      target[offset] = length >>> 8
      target[offset + 1] = length & 0xff
    } else {
      LengthFieldPrepender.putLength(target, offset, field, length, this.endian)
    }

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

    channel.commitStaged()
    return resolved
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
    return (
      size +
      this.lengthAdjustment +
      (this.includesField ? this.lengthFieldLength : 0)
    )
  }

  /**
   * Writes the prefix, refusing lengths that won't fit the field
   * @param out buffer the prefix goes into
   * @param length value after adjustments
   */
  private writeLength(out: ByteBuf, length: number): void {
    const limit = 2 ** (this.lengthFieldLength * 8) - 1
    if (length < 0) throw new EncoderError('Length is negative')
    if (length > Math.min(limit, Number.MAX_SAFE_INTEGER)) {
      throw new EncoderError('Length is too large')
    }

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
