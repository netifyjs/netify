/**
 * Reads a big endian 32 bit number
 * @param bytes where to read
 * @param offset where it starts
 */
export const readUint32 = (bytes: Uint8Array, offset: number): number => {
  return (
    (((bytes[offset] ?? 0) << 24) |
      ((bytes[offset + 1] ?? 0) << 16) |
      ((bytes[offset + 2] ?? 0) << 8) |
      (bytes[offset + 3] ?? 0)) >>>
    0
  )
}
