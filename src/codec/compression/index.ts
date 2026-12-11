import { gunzipSync, zstdDecompressSync } from 'node:zlib'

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
   * Maximum allowed zstd block size in bytes
   */
  private static readonly maxZstdBlockSize: number = 128 * 1024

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
   * Pre-allocated zstd compression level options, or null
   */
  private readonly zstdLevelOption: {
    /**
     * Compression effort level
     */
    readonly level: number
  } | null

  /**
   * Pre-allocated gzip compression level options, or null
   */
  private readonly gzipLevelOption: {
    /**
     * Compression effort level
     */
    readonly level: -1 | 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9
  } | null

  /**
   * Reusable options object passed to native decompression calls
   */
  private readonly decompressOptions: {
    /**
     * Hard output cap for native decompression
     */
    maxOutputLength: number
  }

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
    const level = options.level ?? null
    this.zstdLevelOption =
      level === null || this.algorithm !== 'zstd'
        ? null
        : {
            /**
             * Compression effort level
             */
            level,
          }
    this.gzipLevelOption =
      level === null || this.algorithm !== 'gzip'
        ? null
        : {
            /**
             * Compression effort level
             */
            level: level as -1 | 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9,
          }
    this.decompressOptions = {
      /**
       * Hard output cap for native decompression
       */
      maxOutputLength: this.maxDecompressedBytes,
    }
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
    if (readable < 1) {
      this.fail(context, new DecoderError('Compressed frame is empty'))
    }

    const start = message.readerIndex
    const flag = message.getUint8(start)
    const bodyLength = readable - 1

    if (flag === CompressionCodec.uncompressedFlag) {
      if (bodyLength > this.maxDecompressedBytes) {
        this.fail(context, new DecoderError('Decompressed frame is too large'))
      }

      context.fireChannelRead(message.slice(start + 1, bodyLength))
      return
    }

    if (flag !== CompressionCodec.compressedFlag) {
      this.fail(context, new DecoderError('Compression flag is invalid'))
    }

    if (bodyLength === 0) {
      this.fail(context, new DecoderError('Compressed frame is invalid'))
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
      const declared = CompressionCodec.inspectZstdFrame(compressed)
      if (declared === null) {
        this.fail(context, new DecoderError('Compressed frame is invalid'))
      }

      this.checkLimits(context, declared, ratioLimit)
    }

    const limit = Math.min(this.maxDecompressedBytes, Math.floor(ratioLimit))
    const decompressed = this.decompress(context, compressed, limit, ratioLimit)
    this.checkLimits(context, decompressed.length, ratioLimit)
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
      this.writeFrame(
        context,
        CompressionCodec.uncompressedFlag,
        message.array,
        message.arrayOffset + message.readerIndex,
        size,
      )
      return
    }

    const raw = CompressionCodec.sliceBytes(message, message.readerIndex, size)
    const compressed = this.compress(raw)
    if (compressed.length >= size) {
      this.writeFrame(
        context,
        CompressionCodec.uncompressedFlag,
        message.array,
        message.arrayOffset + message.readerIndex,
        size,
      )
      return
    }

    this.writeFrame(
      context,
      CompressionCodec.compressedFlag,
      compressed,
      0,
      compressed.length,
    )
  }

  /**
   * Stages a flagged frame directly into outbound memory or wraps a fresh buffer
   * @param context pipeline slot
   * @param flag compression header byte
   * @param source payload backing array
   * @param from start offset in source
   * @param length payload byte count
   */
  private writeFrame(
    context: HandlerContext,
    flag: number,
    source: Uint8Array,
    from: number,
    length: number,
  ): void {
    if (context.writesToSocket) {
      const channel = context.channel
      const offset = channel.reserve(length + 1)
      if (offset >= 0) {
        const target = channel.stagingBuffer
        target[offset] = flag
        if (length > 0) {
          ByteBuf.copyBytes(source, from, target, offset + 1, length)
        }

        channel.commit()
        return
      }
    }

    const bytes = new Uint8Array(length + 1)
    bytes[0] = flag
    if (length > 0) ByteBuf.copyBytes(source, from, bytes, 1, length)

    context.write(ByteBuf.wrap(bytes))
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
      if (start === 0 && length === backing.length) {
        return backing as Uint8Array<ArrayBuffer>
      }

      return new Uint8Array(backing.buffer, backing.byteOffset + start, length)
    }

    const copy = new Uint8Array(length)
    ByteBuf.copyBytes(backing, start, copy, 0, length)
    return copy
  }

  /**
   * Validates a single zstd frame with declared content size and returns that size, or null
   * @param bytes compressed zstd frame
   */
  private static inspectZstdFrame(bytes: Uint8Array): number | null {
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
    if ((descriptor & 0x08) !== 0) return null

    const fcsFlag = (descriptor >>> 6) & 0x03
    const singleSegment = (descriptor & 0x20) !== 0
    const hasChecksum = (descriptor & 0x04) !== 0
    const dictIdFlag = descriptor & 0x03
    const dictIdSize = dictIdFlag === 3 ? 4 : dictIdFlag
    const windowSize = singleSegment ? 0 : 1
    const fcsOffset = 5 + windowSize + dictIdSize

    let declared: number
    let offset: number
    if (fcsFlag === 0) {
      if (!singleSegment || bytes.length < fcsOffset + 1) return null
      declared = bytes[fcsOffset] ?? 0
      offset = fcsOffset + 1
    } else if (fcsFlag === 1) {
      if (bytes.length < fcsOffset + 2) return null
      declared =
        ((bytes[fcsOffset] ?? 0) | ((bytes[fcsOffset + 1] ?? 0) << 8)) + 256
      offset = fcsOffset + 2
    } else if (fcsFlag === 2) {
      if (bytes.length < fcsOffset + 4) return null
      declared =
        ((bytes[fcsOffset] ?? 0) |
          ((bytes[fcsOffset + 1] ?? 0) << 8) |
          ((bytes[fcsOffset + 2] ?? 0) << 16) |
          ((bytes[fcsOffset + 3] ?? 0) << 24)) >>>
        0
      offset = fcsOffset + 4
    } else {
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
      declared = high * 0x100000000 + low
      offset = fcsOffset + 8
    }

    for (;;) {
      if (offset + 3 > bytes.length) return null

      const header =
        (bytes[offset] ?? 0) |
        ((bytes[offset + 1] ?? 0) << 8) |
        ((bytes[offset + 2] ?? 0) << 16)
      offset += 3

      const lastBlock = (header & 1) !== 0
      const blockType = (header >>> 1) & 3
      const blockSize = header >>> 3
      if (blockType === 3 || blockSize > CompressionCodec.maxZstdBlockSize) {
        return null
      }

      offset += blockType === 1 ? 1 : blockSize
      if (offset > bytes.length) return null
      if (lastBlock) break
    }

    if (hasChecksum) offset += 4
    if (offset !== bytes.length) return null

    return declared
  }

  /**
   * Closes the channel and throws the decoder error
   * @param context pipeline slot
   * @param error decoder error to raise
   */
  private fail(context: HandlerContext, error: DecoderError): never {
    void context.close()
    throw error
  }

  /**
   * Throws DecoderError if an output size breaches either safety cap
   * @param context pipeline slot
   * @param outputLength uncompressed byte count
   * @param ratioLimit ceiling derived from maxCompressionRatio
   */
  private checkLimits(
    context: HandlerContext,
    outputLength: number,
    ratioLimit: number,
  ): void {
    if (outputLength > this.maxDecompressedBytes) {
      this.fail(context, new DecoderError('Decompressed frame is too large'))
    }

    if (outputLength > ratioLimit) {
      this.fail(context, new DecoderError('Compression ratio is too high'))
    }
  }

  /**
   * Compresses raw bytes with the configured algorithm
   * @param raw uncompressed bytes
   */
  private compress(raw: Uint8Array<ArrayBuffer>): Uint8Array {
    try {
      if (this.algorithm === 'zstd') {
        if (this.zstdLevelOption === null) return Bun.zstdCompressSync(raw)
        return Bun.zstdCompressSync(raw, this.zstdLevelOption)
      }

      if (this.gzipLevelOption === null) return Bun.gzipSync(raw)
      return Bun.gzipSync(raw, this.gzipLevelOption)
    } catch (cause) {
      throw new EncoderError('Compression failed', { cause })
    }
  }

  /**
   * Decompresses payload bytes with a strict native output ceiling
   * @param context pipeline slot
   * @param compressed payload bytes after the flag
   * @param limit hard byte ceiling on native output
   * @param ratioLimit ceiling derived from maxCompressionRatio
   */
  private decompress(
    context: HandlerContext,
    compressed: Uint8Array<ArrayBuffer>,
    limit: number,
    ratioLimit: number,
  ): Uint8Array {
    this.decompressOptions.maxOutputLength = limit
    try {
      if (this.algorithm === 'zstd') {
        return zstdDecompressSync(compressed, this.decompressOptions)
      }

      return gunzipSync(compressed, this.decompressOptions)
    } catch (cause) {
      if (CompressionCodec.isOutputOverflow(cause)) {
        const message =
          Math.floor(ratioLimit) < this.maxDecompressedBytes
            ? 'Compression ratio is too high'
            : 'Decompressed frame is too large'
        this.fail(context, new DecoderError(message, { cause }))
      }

      this.fail(
        context,
        new DecoderError('Compressed frame is invalid', { cause }),
      )
    }
  }

  /**
   * True for native decompression errors caused by exceeding maxOutputLength
   * @param cause thrown decompression error
   */
  private static isOutputOverflow(cause: unknown): boolean {
    if (!(cause instanceof Error)) return false

    const code = (cause as { readonly code?: unknown }).code
    return code === 'ERR_BUFFER_TOO_LARGE'
  }
}
