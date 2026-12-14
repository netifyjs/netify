/**
 * Unmasks WebSocket payloads in place or into a fresh copy
 * @class
 */
export class WebSocketMask {
  /**
   * Shared mask helper instance
   */
  public static readonly shared: WebSocketMask = new WebSocketMask()

  /**
   * Whether the host stores 32 bit words little endian
   */
  private readonly littleEndian: boolean

  /**
   * Detects host byte order for 32-bit word masking
   */
  public constructor() {
    this.littleEndian = new Uint8Array(Uint32Array.of(1).buffer)[0] === 1
  }

  /**
   * Unmasks a payload without copying it and reports whether every byte is 7-bit ASCII
   * @param bytes the input's backing bytes
   * @param keyAt where the masking key starts
   * @param length payload bytes after the key
   */
  public unmaskInPlace(
    bytes: Uint8Array,
    keyAt: number,
    length: number,
  ): boolean {
    const first = bytes[keyAt] ?? 0
    const second = bytes[keyAt + 1] ?? 0
    const third = bytes[keyAt + 2] ?? 0
    const fourth = bytes[keyAt + 3] ?? 0
    const start = keyAt + 4
    let high = 0

    if (length >= 256) {
      const absStart = bytes.byteOffset + start
      const head = (4 - (absStart & 3)) & 3
      for (let index = 0; index < head; index++) {
        const part = index === 0 ? first : index === 1 ? second : third
        const out = (bytes[start + index] ?? 0) ^ part
        bytes[start + index] = out
        high |= out
      }

      const rotated0 =
        head === 0 ? first : head === 1 ? second : head === 2 ? third : fourth
      const rotated1 =
        head === 0 ? second : head === 1 ? third : head === 2 ? fourth : first
      const rotated2 =
        head === 0 ? third : head === 1 ? fourth : head === 2 ? first : second
      const rotated3 =
        head === 0 ? fourth : head === 1 ? first : head === 2 ? second : third
      const word = this.littleEndian
        ? (rotated0 | (rotated1 << 8) | (rotated2 << 16) | (rotated3 << 24)) >>>
          0
        : ((rotated0 << 24) | (rotated1 << 16) | (rotated2 << 8) | rotated3) >>>
          0
      const words = (length - head) >>> 2
      const view = new Uint32Array(bytes.buffer, absStart + head, words)
      let wordHigh = 0
      for (let index = 0; index < words; index++) {
        const out = (view[index] ?? 0) ^ word
        view[index] = out
        wordHigh |= out
      }

      for (let index = head + (words << 2); index < length; index++) {
        const byte = index & 3
        const part =
          byte === 0 ? first : byte === 1 ? second : byte === 2 ? third : fourth
        const out = (bytes[start + index] ?? 0) ^ part
        bytes[start + index] = out
        high |= out
      }

      return (high & 0x80) === 0 && (wordHigh & 0x80808080) === 0
    }

    const whole = length - (length & 3)

    let index = 0
    for (; index < whole; index += 4) {
      const at = start + index
      const byte0 = (bytes[at] ?? 0) ^ first
      const byte1 = (bytes[at + 1] ?? 0) ^ second
      const byte2 = (bytes[at + 2] ?? 0) ^ third
      const byte3 = (bytes[at + 3] ?? 0) ^ fourth
      bytes[at] = byte0
      bytes[at + 1] = byte1
      bytes[at + 2] = byte2
      bytes[at + 3] = byte3
      high |= byte0 | byte1 | byte2 | byte3
    }

    for (; index < length; index++) {
      const byte = index & 3
      const part =
        byte === 0 ? first : byte === 1 ? second : byte === 2 ? third : fourth
      const out = (bytes[start + index] ?? 0) ^ part
      bytes[start + index] = out
      high |= out
    }

    return (high & 0x80) === 0
  }

  /**
   * Copies a masked payload out of the input and unmasks it in the same pass
   * @param bytes the input's backing bytes
   * @param keyAt where the masking key starts
   * @param length payload bytes after the key
   */
  public unmask(bytes: Uint8Array, keyAt: number, length: number): Uint8Array {
    const first = bytes[keyAt] ?? 0
    const second = bytes[keyAt + 1] ?? 0
    const third = bytes[keyAt + 2] ?? 0
    const fourth = bytes[keyAt + 3] ?? 0
    const start = keyAt + 4
    const payload = new Uint8Array(length)
    const whole = length - (length & 3)

    if (length >= 256) {
      const absStart = bytes.byteOffset + start
      if ((absStart & 3) === 0) {
        const words = length >>> 2
        const word = this.littleEndian
          ? (first | (second << 8) | (third << 16) | (fourth << 24)) >>> 0
          : ((first << 24) | (second << 16) | (third << 8) | fourth) >>> 0
        const source = new Uint32Array(bytes.buffer, absStart, words)
        const target = new Uint32Array(payload.buffer, 0, words)
        for (let index = 0; index < words; index++) {
          target[index] = (source[index] ?? 0) ^ word
        }
      } else {
        const word =
          (first | (second << 8) | (third << 16) | (fourth << 24)) >>> 0
        const source = new DataView(bytes.buffer, absStart, length)
        const target = new DataView(payload.buffer, 0, length)
        for (let index = 0; index < whole; index += 4) {
          target.setUint32(index, source.getUint32(index, true) ^ word, true)
        }
      }

      for (let index = whole; index < length; index++) {
        const byte = index & 3
        const part =
          byte === 0 ? first : byte === 1 ? second : byte === 2 ? third : fourth
        payload[index] = (bytes[start + index] ?? 0) ^ part
      }

      return payload
    }

    let index = 0
    for (; index < whole; index += 4) {
      payload[index] = (bytes[start + index] ?? 0) ^ first
      payload[index + 1] = (bytes[start + index + 1] ?? 0) ^ second
      payload[index + 2] = (bytes[start + index + 2] ?? 0) ^ third
      payload[index + 3] = (bytes[start + index + 3] ?? 0) ^ fourth
    }

    for (; index < length; index++) {
      const byte = index & 3
      const part =
        byte === 0 ? first : byte === 1 ? second : byte === 2 ? third : fourth
      payload[index] = (bytes[start + index] ?? 0) ^ part
    }

    return payload
  }
}
