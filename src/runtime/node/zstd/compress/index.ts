/**
 * Zstandard compression function signature on node:zlib
 */
export type ZstdCompressSync = (
  input: Uint8Array,
  options?: {
    /**
     * Numeric Zstandard parameter map
     */
    readonly params?: Readonly<Record<number, number>>
  },
) => Buffer
