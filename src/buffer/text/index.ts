import { Buffer } from 'node:buffer'

import { RuntimeBytesHelper } from '../../runtime/bytes/index.ts'
import type { RuntimeBytes } from '../../runtime/types/index.ts'

/**
 * UTF-8 encoding helpers for byte buffers
 * @class
 */
export class BufferText {
  /**
   * Shared singleton instance
   */
  public static readonly shared: BufferText = new BufferText()

  /**
   * Runtime byte helpers cached for UTF-8 writes
   */
  private readonly bytes: RuntimeBytes

  /**
   * Prevents external instantiation
   */
  private constructor() {
    this.bytes = RuntimeBytesHelper.shared
  }

  /**
   * UTF-8 encodes a non-empty string into a fresh array
   * @param value text to encode
   */
  public encode(value: string): Uint8Array {
    const length = value.length
    if (length <= 128) {
      const bytes = new Uint8Array(length)
      let ascii = true
      for (let index = 0; index < length; index++) {
        const code = value.charCodeAt(index)
        if (code > 0x7f) {
          ascii = false
          break
        }

        bytes[index] = code
      }

      if (ascii) return bytes
    }

    const size = Buffer.byteLength(value, 'utf8')
    const bytes = new Uint8Array(size)
    this.bytes.utf8Write(bytes, value, 0, size)
    return bytes
  }

  /**
   * UTF-8 byte length of a string
   * @param value text to measure
   */
  public byteLength(value: string): number {
    return Buffer.byteLength(value, 'utf8')
  }

  /**
   * UTF-8 encodes a string directly into a byte array and returns bytes written
   * @param value text to encode
   * @param target array receiving the bytes
   * @param offset where to start writing
   * @param length UTF-8 byte length of value
   */
  public write(
    value: string,
    target: Uint8Array,
    offset: number,
    length: number,
  ): number {
    if (length === 0) return 0

    if (length === value.length) {
      if (length <= 128) {
        for (let index = 0; index < length; index++) {
          target[offset + index] = value.charCodeAt(index)
        }

        return length
      }

      return this.bytes.latin1Write(target, value, offset, length)
    }

    return this.bytes.utf8Write(target, value, offset, length)
  }
}
