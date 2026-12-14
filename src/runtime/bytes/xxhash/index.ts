import { Buffer } from 'node:buffer'

/**
 * Pure JavaScript xxHash32 implementation
 * @class
 */
export class XxHash32 {
  /**
   * Shared singleton instance
   */
  public static readonly shared: XxHash32 = new XxHash32()

  /**
   * xxHash32 prime 1
   */
  private static readonly prime1: number = 2654435761

  /**
   * xxHash32 prime 2
   */
  private static readonly prime2: number = 2246822519

  /**
   * xxHash32 prime 3
   */
  private static readonly prime3: number = 3266489917

  /**
   * xxHash32 prime 4
   */
  private static readonly prime4: number = 668265263

  /**
   * xxHash32 prime 5
   */
  private static readonly prime5: number = 374761393

  /**
   * Prevents external instantiation
   */
  private constructor() {
    return
  }

  /**
   * Unsigned 32-bit xxHash32 of a UTF-8 string
   * @param input string to hash
   */
  public hash(input: string): number {
    const length = input.length
    const prime1 = XxHash32.prime1
    const prime2 = XxHash32.prime2
    const prime3 = XxHash32.prime3
    const prime4 = XxHash32.prime4
    const prime5 = XxHash32.prime5

    let offset = 0
    let nonAscii = 0
    let hash: number

    if (length >= 16) {
      let lane1 = (prime1 + prime2) | 0
      let lane2 = prime2 | 0
      let lane3 = 0
      let lane4 = -prime1 | 0
      const limit = length - 16

      while (offset <= limit) {
        const byte0 = input.charCodeAt(offset)
        const byte1 = input.charCodeAt(offset + 1)
        const byte2 = input.charCodeAt(offset + 2)
        const byte3 = input.charCodeAt(offset + 3)
        const byte4 = input.charCodeAt(offset + 4)
        const byte5 = input.charCodeAt(offset + 5)
        const byte6 = input.charCodeAt(offset + 6)
        const byte7 = input.charCodeAt(offset + 7)
        const byte8 = input.charCodeAt(offset + 8)
        const byte9 = input.charCodeAt(offset + 9)
        const byte10 = input.charCodeAt(offset + 10)
        const byte11 = input.charCodeAt(offset + 11)
        const byte12 = input.charCodeAt(offset + 12)
        const byte13 = input.charCodeAt(offset + 13)
        const byte14 = input.charCodeAt(offset + 14)
        const byte15 = input.charCodeAt(offset + 15)

        nonAscii |=
          byte0 |
          byte1 |
          byte2 |
          byte3 |
          byte4 |
          byte5 |
          byte6 |
          byte7 |
          byte8 |
          byte9 |
          byte10 |
          byte11 |
          byte12 |
          byte13 |
          byte14 |
          byte15
        if (nonAscii >= 0x80) {
          return this.hashBytes(Buffer.from(input, 'utf8'))
        }

        lane1 = this.round(
          lane1,
          byte0 | (byte1 << 8) | (byte2 << 16) | (byte3 << 24),
        )
        lane2 = this.round(
          lane2,
          byte4 | (byte5 << 8) | (byte6 << 16) | (byte7 << 24),
        )
        lane3 = this.round(
          lane3,
          byte8 | (byte9 << 8) | (byte10 << 16) | (byte11 << 24),
        )
        lane4 = this.round(
          lane4,
          byte12 | (byte13 << 8) | (byte14 << 16) | (byte15 << 24),
        )
        offset += 16
      }

      hash =
        (this.rotateLeft(lane1, 1) +
          this.rotateLeft(lane2, 7) +
          this.rotateLeft(lane3, 12) +
          this.rotateLeft(lane4, 18)) |
        0
    } else {
      hash = prime5 | 0
    }

    hash = (hash + length) | 0

    while (offset <= length - 4) {
      const byte0 = input.charCodeAt(offset)
      const byte1 = input.charCodeAt(offset + 1)
      const byte2 = input.charCodeAt(offset + 2)
      const byte3 = input.charCodeAt(offset + 3)

      nonAscii |= byte0 | byte1 | byte2 | byte3
      if (nonAscii >= 0x80) {
        return this.hashBytes(Buffer.from(input, 'utf8'))
      }

      const lane = byte0 | (byte1 << 8) | (byte2 << 16) | (byte3 << 24)
      hash = Math.imul(
        this.rotateLeft((hash + Math.imul(lane, prime3)) | 0, 17),
        prime4,
      )
      offset += 4
    }

    while (offset < length) {
      const byte = input.charCodeAt(offset)
      if (byte >= 0x80) {
        return this.hashBytes(Buffer.from(input, 'utf8'))
      }

      hash = Math.imul(
        this.rotateLeft((hash + Math.imul(byte, prime5)) | 0, 11),
        prime1,
      )
      offset += 1
    }

    hash ^= hash >>> 15
    hash = Math.imul(hash, prime2)
    hash ^= hash >>> 13
    hash = Math.imul(hash, prime3)
    hash ^= hash >>> 16

    return hash >>> 0
  }

  /**
   * Unsigned 32-bit xxHash32 of raw UTF-8 bytes
   * @param bytes encoded bytes
   */
  private hashBytes(bytes: Uint8Array): number {
    const length = bytes.length
    const prime1 = XxHash32.prime1
    const prime2 = XxHash32.prime2
    const prime3 = XxHash32.prime3
    const prime4 = XxHash32.prime4
    const prime5 = XxHash32.prime5

    let offset = 0
    let hash: number

    if (length >= 16) {
      let lane1 = (prime1 + prime2) | 0
      let lane2 = prime2 | 0
      let lane3 = 0
      let lane4 = -prime1 | 0
      const limit = length - 16

      while (offset <= limit) {
        lane1 = this.round(lane1, this.readUint32Le(bytes, offset))
        lane2 = this.round(lane2, this.readUint32Le(bytes, offset + 4))
        lane3 = this.round(lane3, this.readUint32Le(bytes, offset + 8))
        lane4 = this.round(lane4, this.readUint32Le(bytes, offset + 12))
        offset += 16
      }

      hash =
        (this.rotateLeft(lane1, 1) +
          this.rotateLeft(lane2, 7) +
          this.rotateLeft(lane3, 12) +
          this.rotateLeft(lane4, 18)) |
        0
    } else {
      hash = prime5 | 0
    }

    hash = (hash + length) | 0

    while (offset <= length - 4) {
      const lane = this.readUint32Le(bytes, offset)
      hash = Math.imul(
        this.rotateLeft((hash + Math.imul(lane, prime3)) | 0, 17),
        prime4,
      )
      offset += 4
    }

    while (offset < length) {
      const byte = bytes[offset] ?? 0
      hash = Math.imul(
        this.rotateLeft((hash + Math.imul(byte, prime5)) | 0, 11),
        prime1,
      )
      offset += 1
    }

    hash ^= hash >>> 15
    hash = Math.imul(hash, prime2)
    hash ^= hash >>> 13
    hash = Math.imul(hash, prime3)
    hash ^= hash >>> 16

    return hash >>> 0
  }

  /**
   * Reads a little-endian 32-bit word
   * @param bytes source bytes
   * @param offset byte index
   */
  private readUint32Le(bytes: Uint8Array, offset: number): number {
    return (
      (bytes[offset] ?? 0) |
      ((bytes[offset + 1] ?? 0) << 8) |
      ((bytes[offset + 2] ?? 0) << 16) |
      ((bytes[offset + 3] ?? 0) << 24) |
      0
    )
  }

  /**
   * Performs one xxHash32 accumulator round
   * @param accumulator current lane value
   * @param input next 32-bit lane
   */
  private round(accumulator: number, input: number): number {
    const mixed = (accumulator + Math.imul(input, XxHash32.prime2)) | 0
    return Math.imul(this.rotateLeft(mixed, 13), XxHash32.prime1)
  }

  /**
   * Rotates a 32-bit integer left by bits positions
   * @param value integer to rotate
   * @param bits rotation count
   */
  private rotateLeft(value: number, bits: number): number {
    return (value << bits) | (value >>> (32 - bits))
  }
}
