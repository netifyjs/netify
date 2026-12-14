/**
 * Writes a big endian 32 bit number
 * @param bytes where to write
 * @param offset where it starts
 * @param value the number
 */
export const writeUint32 = (
  bytes: Uint8Array,
  offset: number,
  value: number,
): void => {
  bytes[offset] = value >>> 24
  bytes[offset + 1] = (value >>> 16) & 0xff
  bytes[offset + 2] = (value >>> 8) & 0xff
  bytes[offset + 3] = value & 0xff
}
