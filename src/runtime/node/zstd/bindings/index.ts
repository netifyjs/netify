import type { ZstdCompressSync } from '../compress/index.ts'

/**
 * Optional Zstandard bindings on node:zlib
 */
export type ZlibWithZstd = {
  /**
   * Compresses bytes with Zstandard
   */
  readonly zstdCompressSync?: ZstdCompressSync

  /**
   * Numeric zlib and Zstandard constants
   */
  readonly constants: {
    /**
     * Zstandard compression level parameter identifier
     */
    readonly ZSTD_c_compressionLevel?: number
  }
}
