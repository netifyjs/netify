/**
 * Byte and sequence searches over a backing array
 * @class
 */
export class BufferSearch {
  /**
   * Shared singleton instance
   */
  public static readonly shared: BufferSearch = new BufferSearch()

  /**
   * Longest range scanned directly in JS
   */
  private static readonly loopLimit: number = 64

  /**
   * Longest shared-array search done by hand
   */
  private static readonly scanAt: number = 256

  /**
   * Minimum trailing slack allowed for a direct native byte search
   */
  private static readonly indexWindow: number = 4096

  /**
   * Prevents external instantiation
   */
  private constructor() {
    return
  }

  /**
   * First index of a byte in storage between start and end, or -1
   * @param storage backing byte array
   * @param value byte to look for
   * @param start first index to check
   * @param end stops before this index
   */
  public byte(
    storage: Uint8Array,
    value: number,
    start: number,
    end: number,
  ): number {
    const size = end - start
    if (size <= BufferSearch.loopLimit) {
      for (let index = start; index < end; index++) {
        if (storage[index] === value) return index
      }

      return -1
    }

    if (storage.length - end <= Math.max(size, BufferSearch.indexWindow)) {
      const index = storage.indexOf(value, start)
      return index < end ? index : -1
    }

    if (size <= BufferSearch.scanAt) {
      for (let index = start; index < end; index++) {
        if (storage[index] === value) return index
      }

      return -1
    }

    const index = storage.subarray(start, end).indexOf(value)
    return index === -1 ? -1 : start + index
  }

  /**
   * First index of a byte sequence in storage between start and end, or -1
   * @param storage backing byte array
   * @param needle sequence to look for
   * @param start first index to check
   * @param end stops before this index
   */
  public bytes(
    storage: Uint8Array,
    needle: Uint8Array,
    start: number,
    end: number,
  ): number {
    const first = needle[0]
    if (first === undefined) return start

    const limit = end - needle.length + 1
    let index = this.byte(storage, first, start, limit)
    while (index !== -1) {
      if (this.matches(storage, index, needle)) return index

      index = this.byte(storage, first, index + 1, limit)
    }

    return -1
  }

  /**
   * Checks the remaining bytes of a candidate match after byte zero
   * @param storage backing byte array
   * @param index where the candidate starts
   * @param needle sequence to compare
   */
  private matches(
    storage: Uint8Array,
    index: number,
    needle: Uint8Array,
  ): boolean {
    for (let offset = 1; offset < needle.length; offset++) {
      if (storage[index + offset] !== needle[offset]) return false
    }

    return true
  }
}
