import type { CompressionAlgorithm } from '../algorithm/index.ts'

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
