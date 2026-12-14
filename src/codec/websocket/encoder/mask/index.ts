/**
 * Generates WebSocket masking keys and masks payloads in place or while copying
 * @class
 */
export class WebSocketMasker {
  /**
   * Shared masker instance
   */
  public static readonly shared: WebSocketMasker = new WebSocketMasker()

  /**
   * Whether the host stores 32 bit words little endian
   */
  private readonly littleEndian: boolean

  /**
   * Pool of random bytes for mask keys
   */
  private readonly entropy: Uint8Array<ArrayBuffer>

  /**
   * Offset of the next fresh byte, past the end to start with
   */
  private cursor: number

  /**
   * Detects host byte order and allocates the mask entropy pool
   */
  public constructor() {
    this.littleEndian = new Uint8Array(Uint32Array.of(1).buffer)[0] === 1
    this.entropy = new Uint8Array(4096)
    this.cursor = 4096
  }

  /**
   * XORs the payload with the four byte mask key, which also undoes it
   * @param bytes changed in place
   * @param key four byte mask key
   */
  public mask(bytes: Uint8Array, key: Uint8Array): Uint8Array {
    this.xor(bytes, bytes, 0, key, 0)

    return bytes
  }

  /**
   * Writes four fresh mask key bytes into target and returns their pool offset
   * @param target buffer receiving the key
   * @param offset first byte to write
   */
  public writeKey(target: Uint8Array, offset: number): number {
    const start = this.nextKey()
    const entropy = this.entropy
    for (let index = 0; index < 4; index++) {
      target[offset + index] = entropy[start + index] ?? 0
    }

    return start
  }

  /**
   * Masks bytes using a four byte key previously taken from the entropy pool
   * @param source payload to read from
   * @param target buffer to write into
   * @param offset first byte to write in the target
   * @param start position of the key in the entropy pool
   * @param from first payload byte in the source
   * @param length payload bytes to mask
   */
  public xorPooled(
    source: Uint8Array,
    target: Uint8Array,
    offset: number,
    start: number,
    from = 0,
    length: number = source.length,
  ): void {
    this.xor(source, target, offset, this.entropy, start, from, length)
  }

  /**
   * Masks while copying, 32 bits at a time for larger payloads
   * @param source payload to read from
   * @param target buffer to write into
   * @param offset first byte to write in the target
   * @param key any array with the four key bytes in it
   * @param start position of the key within that array
   * @param from first payload byte in the source
   * @param length payload bytes to mask
   */
  public xor(
    source: Uint8Array,
    target: Uint8Array,
    offset: number,
    key: Uint8Array,
    start: number,
    from = 0,
    length: number = source.length,
  ): void {
    const first = key[start] ?? 0
    const second = key[start + 1] ?? 0
    const third = key[start + 2] ?? 0
    const fourth = key[start + 3] ?? 0
    const whole = length - (length & 3)

    if (length >= 256) {
      const absSrc = source.byteOffset + from
      const absDst = target.byteOffset + offset
      if ((absSrc & 3) === (absDst & 3)) {
        const head = (4 - (absDst & 3)) & 3
        for (let index = 0; index < head; index++) {
          const part = index === 0 ? first : index === 1 ? second : third
          target[offset + index] = (source[from + index] ?? 0) ^ part
        }

        const r0 =
          head === 0 ? first : head === 1 ? second : head === 2 ? third : fourth
        const r1 =
          head === 0 ? second : head === 1 ? third : head === 2 ? fourth : first
        const r2 =
          head === 0 ? third : head === 1 ? fourth : head === 2 ? first : second
        const r3 =
          head === 0 ? fourth : head === 1 ? first : head === 2 ? second : third
        const word = this.littleEndian
          ? (r0 | (r1 << 8) | (r2 << 16) | (r3 << 24)) >>> 0
          : ((r0 << 24) | (r1 << 16) | (r2 << 8) | r3) >>> 0
        const words = (length - head) >>> 2
        const dst = new Uint32Array(target.buffer, absDst + head, words)
        if (source === target && from === offset) {
          for (let index = 0; index < words; index++) {
            dst[index] = (dst[index] ?? 0) ^ word
          }
        } else {
          const src = new Uint32Array(source.buffer, absSrc + head, words)
          for (let index = 0; index < words; index++) {
            dst[index] = (src[index] ?? 0) ^ word
          }
        }

        for (let index = head + (words << 2); index < length; index++) {
          const byte = index & 3
          const part =
            byte === 0
              ? first
              : byte === 1
                ? second
                : byte === 2
                  ? third
                  : fourth
          target[offset + index] = (source[from + index] ?? 0) ^ part
        }

        return
      }

      const word =
        (first | (second << 8) | (third << 16) | (fourth << 24)) >>> 0
      const src = new DataView(source.buffer, absSrc, length)
      const dst = new DataView(target.buffer, absDst, length)
      for (let index = 0; index < whole; index += 4) {
        dst.setUint32(index, src.getUint32(index, true) ^ word, true)
      }

      for (let index = whole; index < length; index++) {
        const byte = index & 3
        const part =
          byte === 0 ? first : byte === 1 ? second : byte === 2 ? third : fourth
        target[offset + index] = (source[from + index] ?? 0) ^ part
      }

      return
    }

    let index = 0
    for (; index < whole; index += 4) {
      target[offset + index] = (source[from + index] ?? 0) ^ first
      target[offset + index + 1] = (source[from + index + 1] ?? 0) ^ second
      target[offset + index + 2] = (source[from + index + 2] ?? 0) ^ third
      target[offset + index + 3] = (source[from + index + 3] ?? 0) ^ fourth
    }

    for (; index < length; index++) {
      const byte = index & 3
      const part =
        byte === 0 ? first : byte === 1 ? second : byte === 2 ? third : fourth
      target[offset + index] = (source[from + index] ?? 0) ^ part
    }
  }

  /**
   * Offset of four fresh bytes in the pool
   */
  private nextKey(): number {
    if (this.cursor + 4 > this.entropy.length) {
      crypto.getRandomValues(this.entropy)
      this.cursor = 0
    }

    const start = this.cursor
    this.cursor += 4
    return start
  }
}
