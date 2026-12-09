import { ByteBuf } from '../../buffer/index.ts'
import type { HandlerContext } from '../../channel/context/index.ts'
import { DuplexHandlerAdapter } from '../../channel/handler/duplex/index.ts'
import { DecoderError, EncoderError } from '../error/index.ts'

/**
 * Compression algorithms supported by CompressionCodec
 */
export type CompressionAlgorithm = 'zstd' | 'gzip'

/**
 * Settings for CompressionCodec
 */
export type CompressionOptions = {
  /**
   * Compression algorithm, zstd by default
   */
  readonly algorithm?: CompressionAlgorithm

  /**
   * Payloads smaller than this many bytes go raw, 256 by default
   */
  readonly minBytes?: number

  /**
   * Cap on decompressed frame size in bytes, 16 MiB by default
   */
  readonly maxDecompressedBytes?: number

  /**
   * Maximum allowed expansion ratio over compressed bytes, 100 by default
   */
  readonly maxCompressionRatio?: number

  /**
   * Optional algorithm compression level
   */
  readonly level?: number
}

/**
 * Compresses and decompresses framed ByteBuf messages with a 1-byte header flag
 * @class
 */
export class CompressionCodec extends DuplexHandlerAdapter {
  /**
   * Flag byte marking a raw payload
   */
  public static readonly uncompressedFlag: number = 0x00

  /**
   * Flag byte marking a compressed payload
   */
  public static readonly compressedFlag: number = 0x01

  /**
   * Default payload threshold in bytes
   */
  public static readonly defaultMinBytes: number = 256

  /**
   * Default decompressed frame cap, 16 MiB
   */
  public static readonly defaultMaxDecompressedBytes: number = 16 * 1024 * 1024

  /**
   * Default decompression expansion ratio cap
   */
  public static readonly defaultMaxCompressionRatio: number = 100

  /**
   * Floor for ratio checks on tiny compressed frames
   */
  private static readonly ratioFloor: number = 1024

  /**
   * Selected compression algorithm
   */
  private readonly algorithm: CompressionAlgorithm

  /**
   * Minimum payload size in bytes to compress
   */
  private readonly minBytes: number

  /**
   * Maximum allowed decompressed output size
   */
  private readonly maxDecompressedBytes: number

  /**
   * Maximum allowed expansion ratio
   */
  private readonly maxCompressionRatio: number

  /**
   * Optional compression level, or null
   */
  private readonly level: number | null

  /**
   * Validates compression settings
   * @param options algorithm, threshold and safety caps
   */
  public constructor(options: CompressionOptions = {}) {
    super()

    const reason = CompressionCodec.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    this.algorithm = options.algorithm ?? 'zstd'
    this.minBytes = options.minBytes ?? CompressionCodec.defaultMinBytes
    this.maxDecompressedBytes =
      options.maxDecompressedBytes ??
      CompressionCodec.defaultMaxDecompressedBytes
    this.maxCompressionRatio =
      options.maxCompressionRatio ?? CompressionCodec.defaultMaxCompressionRatio
    this.level = options.level ?? null
  }

  /**
   * Decompresses framed ByteBuf payloads and passes other messages on
   * @param context pipeline slot
   * @param message inbound framed message
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    if (!(message instanceof ByteBuf)) {
      context.fireChannelRead(message)
      return
    }

    const readable = message.readableBytes
    if (readable < 1) throw new DecoderError('Compressed frame is empty')

    const start = message.readerIndex
    const flag = message.getUint8(start)
    const bodyLength = readable - 1

    if (flag === CompressionCodec.uncompressedFlag) {
      if (bodyLength > this.maxDecompressedBytes) {
        throw new DecoderError('Decompressed frame is too large')
      }

      context.fireChannelRead(message.slice(start + 1, bodyLength))
      return
    }

    if (flag !== CompressionCodec.compressedFlag) {
      throw new DecoderError('Compression flag is invalid')
    }

    if (bodyLength === 0) {
      throw new DecoderError('Compressed frame is invalid')
    }

    const compressed = CompressionCodec.sliceBytes(
      message,
      start + 1,
      bodyLength,
    )
    const ratioLimit = Math.max(
      CompressionCodec.ratioFloor,
      compressed.length * this.maxCompressionRatio,
    )

    if (this.algorithm === 'zstd') {
      const declared = CompressionCodec.zstdContentSize(compressed)
      if (declared !== null) {
        this.checkLimits(declared, ratioLimit)
      }
    }

    const decompressed = this.decompress(compressed)
    this.checkLimits(decompressed.length, ratioLimit)
    context.fireChannelRead(ByteBuf.wrap(decompressed))
  }

  /**
   * Compresses ByteBuf frames at or above minBytes and prefixes the flag byte
   * @param context pipeline slot
   * @param message outbound framed message
   */
  public override write(context: HandlerContext, message: unknown): void {
    if (!(message instanceof ByteBuf)) {
      context.write(message)
      return
    }

    const size = message.readableBytes
    if (size < this.minBytes) {
      const out = ByteBuf.allocate(size + 1)
      out.writeUint8(CompressionCodec.uncompressedFlag)
      if (size > 0) out.writeBytes(message, message.readerIndex, size)
      context.write(out)
      return
    }

    const raw = CompressionCodec.sliceBytes(message, message.readerIndex, size)
    const compressed = this.compress(raw)
    const out = ByteBuf.allocate(compressed.length + 1)
    out.writeUint8(CompressionCodec.compressedFlag)
    out.writeBytes(compressed)
    context.write(out)
  }

  /**
   * Validates options before constructing the codec
   * @param options caller settings
   */
  private static refusal(options: CompressionOptions): string | null {
    const algorithm: string = options.algorithm ?? 'zstd'
    if (algorithm !== 'zstd' && algorithm !== 'gzip') {
      return 'Compression algorithm is invalid'
    }

    const minBytes = options.minBytes ?? CompressionCodec.defaultMinBytes
    if (!Number.isInteger(minBytes) || minBytes < 0) {
      return 'Minimum bytes is invalid'
    }

    const maxBytes =
      options.maxDecompressedBytes ??
      CompressionCodec.defaultMaxDecompressedBytes
    if (!Number.isSafeInteger(maxBytes) || maxBytes <= 0) {
      return 'Maximum decompressed size is invalid'
    }

    const maxRatio =
      options.maxCompressionRatio ?? CompressionCodec.defaultMaxCompressionRatio
    if (!Number.isFinite(maxRatio) || maxRatio <= 0) {
      return 'Maximum compression ratio is invalid'
    }

    const level = options.level
    if (level !== undefined) {
      if (!Number.isInteger(level)) return 'Compression level is invalid'
      if (algorithm === 'zstd' && (level < 1 || level > 22)) {
        return 'Compression level is invalid'
      }

      if (algorithm === 'gzip' && (level < -1 || level > 9)) {
        return 'Compression level is invalid'
      }
    }

    return null
  }

  /**
   * Returns a Uint8Array backed by an ArrayBuffer for a ByteBuf range
   * @param buffer source buffer
   * @param offset reader-relative start offset
   * @param length byte count
   */
  private static sliceBytes(
    buffer: ByteBuf,
    offset: number,
    length: number,
  ): Uint8Array<ArrayBuffer> {
    const backing = buffer.array
    const start = buffer.arrayOffset + offset
    if (backing.buffer instanceof ArrayBuffer) {
      return new Uint8Array(backing.buffer, backing.byteOffset + start, length)
    }

    const copy = new Uint8Array(length)
    copy.set(backing.subarray(start, start + length))
    return copy
  }

  /**
   * Reads the declared content size from a zstd frame header, or null
   * @param bytes compressed zstd frame
   */
  private static zstdContentSize(bytes: Uint8Array): number | null {
    if (bytes.length < 5) return null
    if (
      bytes[0] !== 0x28 ||
      bytes[1] !== 0xb5 ||
      bytes[2] !== 0x2f ||
      bytes[3] !== 0xfd
    ) {
      return null
    }

    const descriptor = bytes[4] ?? 0
    const fcsFlag = (descriptor >>> 6) & 0x03
    const singleSegment = (descriptor & 0x20) !== 0
    const dictIdFlag = descriptor & 0x03
    const dictIdSize = dictIdFlag === 3 ? 4 : dictIdFlag
    const windowSize = singleSegment ? 0 : 1
    const fcsOffset = 5 + windowSize + dictIdSize

    if (fcsFlag === 0) {
      if (!singleSegment || bytes.length < fcsOffset + 1) return null
      return bytes[fcsOffset] ?? 0
    }

    if (fcsFlag === 1) {
      if (bytes.length < fcsOffset + 2) return null
      return (
        ((bytes[fcsOffset] ?? 0) | ((bytes[fcsOffset + 1] ?? 0) << 8)) + 256
      )
    }

    if (fcsFlag === 2) {
      if (bytes.length < fcsOffset + 4) return null
      return (
        ((bytes[fcsOffset] ?? 0) |
          ((bytes[fcsOffset + 1] ?? 0) << 8) |
          ((bytes[fcsOffset + 2] ?? 0) << 16) |
          ((bytes[fcsOffset + 3] ?? 0) << 24)) >>>
        0
      )
    }

    if (bytes.length < fcsOffset + 8) return null
    const low =
      ((bytes[fcsOffset] ?? 0) |
        ((bytes[fcsOffset + 1] ?? 0) << 8) |
        ((bytes[fcsOffset + 2] ?? 0) << 16) |
        ((bytes[fcsOffset + 3] ?? 0) << 24)) >>>
      0
    const high =
      ((bytes[fcsOffset + 4] ?? 0) |
        ((bytes[fcsOffset + 5] ?? 0) << 8) |
        ((bytes[fcsOffset + 6] ?? 0) << 16) |
        ((bytes[fcsOffset + 7] ?? 0) << 24)) >>>
      0
    return high * 0x100000000 + low
  }

  /**
   * Throws DecoderError if an output size breaches either safety cap
   * @param outputLength uncompressed byte count
   * @param ratioLimit ceiling derived from maxCompressionRatio
   */
  private checkLimits(outputLength: number, ratioLimit: number): void {
    if (outputLength > this.maxDecompressedBytes) {
      throw new DecoderError('Decompressed frame is too large')
    }

    if (outputLength > ratioLimit) {
      throw new DecoderError('Compression ratio is too high')
    }
  }

  /**
   * Compresses raw bytes with the configured algorithm
   * @param raw uncompressed bytes
   */
  private compress(raw: Uint8Array<ArrayBuffer>): Uint8Array {
    try {
      if (this.algorithm === 'zstd') {
        if (this.level === null) return Bun.zstdCompressSync(raw)
        return Bun.zstdCompressSync(raw, {
          /**
           * Compression effort level
           */
          level: this.level,
        })
      }

      if (this.level === null) return Bun.gzipSync(raw)
      return Bun.gzipSync(raw, {
        /**
         * Compression effort level
         */
        level: this.level as -1 | 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9,
      })
    } catch (cause) {
      throw new EncoderError('Compression failed', { cause })
    }
  }

  /**
   * Decompresses payload bytes with the configured algorithm
   * @param compressed payload bytes after the flag
   */
  private decompress(compressed: Uint8Array<ArrayBuffer>): Uint8Array {
    try {
      if (this.algorithm === 'zstd') {
        return Bun.zstdDecompressSync(compressed)
      }

      return Bun.gunzipSync(compressed)
    } catch (cause) {
      throw new DecoderError('Compressed frame is invalid', { cause })
    }
  }
}
