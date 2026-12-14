/**
 * Inspects RFC 8878 zstd frames to verify structure and read declared content size
 * @class
 */
export class ZstdFrameInspector {
  /**
   * Shared zstd frame inspector instance
   */
  public static readonly shared: ZstdFrameInspector = new ZstdFrameInspector()

  /**
   * Maximum allowed zstd block size in bytes
   */
  private readonly maxBlockSize: number

  /**
   * Sets the RFC 8878 maximum block size cap
   */
  public constructor() {
    this.maxBlockSize = 128 * 1024
  }

  /**
   * Checks a single zstd frame with declared content size and returns that size, or null
   * @param bytes compressed zstd frame
   */
  public inspect(bytes: Uint8Array): number | null {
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
      if (blockType === 3 || blockSize > this.maxBlockSize) {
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
}
