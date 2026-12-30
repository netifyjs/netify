import { Buffer } from 'node:buffer'

import type { RuntimeBytes } from '../../types/bytes/index.ts'
import { Base64Codec } from '../base64/index.ts'
import { NativeBytes } from '../native/index.ts'
import { XxHash32 } from '../xxhash/index.ts'

/**
 * Byte slice, write, copy, base64 and xxHash32 helpers
 * @class
 */
export class RuntimeBytesHelper implements RuntimeBytes {
  /**
   * Longest array native copy is slow on, or 0
   */
  private static readonly slowCopyLength: number =
    NativeBytes.shared.slowCopyLength

  /**
   * Native Buffer copy helper, or null
   */
  private static readonly bufferCopy: NativeBytes['copy'] =
    NativeBytes.shared.copy

  /**
   * Shared singleton instance
   */
  public static readonly shared: RuntimeBytesHelper = new RuntimeBytesHelper()

  /**
   * Native Buffer utf8Slice helper, or null
   */
  private readonly nativeUtf8Slice: NativeBytes['utf8Slice']

  /**
   * Native Buffer utf8Write helper, or null
   */
  private readonly nativeUtf8Write: NativeBytes['utf8Write']

  /**
   * Native Buffer latin1Slice helper, or null
   */
  private readonly nativeLatin1Slice: NativeBytes['latin1Slice']

  /**
   * Native Buffer latin1Write helper, or null
   */
  private readonly nativeLatin1Write: NativeBytes['latin1Write']

  /**
   * Native Buffer copy helper, or null
   */
  private readonly nativeCopy: NativeBytes['copy']

  /**
   * Fallback UTF-8 decoder, or null
   */
  private decoder: TextDecoder | null

  /**
   * Fallback UTF-8 encoder, or null
   */
  private encoder: TextEncoder | null

  /**
   * Caches native Buffer prototype helpers directly on this instance
   */
  public constructor() {
    const native = NativeBytes.shared
    this.nativeUtf8Slice = native.utf8Slice
    this.nativeUtf8Write = native.utf8Write
    this.nativeLatin1Slice = native.latin1Slice
    this.nativeLatin1Write = native.latin1Write
    this.nativeCopy = native.copy
    this.decoder = null
    this.encoder = null
  }

  /**
   * Decodes a UTF-8 range from a byte array
   * @param bytes source array
   * @param start starting offset
   * @param end exclusive ending offset
   */
  public utf8Slice(bytes: Uint8Array, start: number, end: number): string {
    const slice = this.nativeUtf8Slice
    if (slice !== null) return slice.call(bytes, start, end)

    this.decoder ??= new TextDecoder('utf-8')
    return this.decoder.decode(bytes.subarray(start, end))
  }

  /**
   * Encodes UTF-8 into a byte array
   * @param target destination array
   * @param text string to encode
   * @param offset starting offset
   * @param length byte cap
   */
  public utf8Write(
    target: Uint8Array,
    text: string,
    offset: number,
    length: number,
  ): number {
    const write = this.nativeUtf8Write
    if (write !== null) return write.call(target, text, offset, length)

    this.encoder ??= new TextEncoder()
    const result = this.encoder.encodeInto(
      text,
      target.subarray(offset, offset + length),
    )
    return result.written
  }

  /**
   * Decodes a Latin-1 range from a byte array
   * @param bytes source array
   * @param start starting offset
   * @param end exclusive ending offset
   */
  public latin1Slice(bytes: Uint8Array, start: number, end: number): string {
    const slice = this.nativeLatin1Slice
    if (slice !== null) return slice.call(bytes, start, end)

    return Buffer.from(
      bytes.buffer,
      bytes.byteOffset + start,
      end - start,
    ).toString('latin1')
  }

  /**
   * Encodes Latin-1 into a byte array
   * @param target destination array
   * @param text string to encode
   * @param offset starting offset
   * @param length byte cap
   */
  public latin1Write(
    target: Uint8Array,
    text: string,
    offset: number,
    length: number,
  ): number {
    const write = this.nativeLatin1Write
    if (write !== null) return write.call(target, text, offset, length)

    const limit = Math.min(
      text.length,
      length,
      Math.max(0, target.length - offset),
    )
    for (let index = 0; index < limit; index++) {
      target[offset + index] = text.charCodeAt(index) & 0xff
    }

    return limit
  }

  /**
   * Copies a byte range from one array into another
   * @param source array to read from
   * @param target array to write into
   * @param targetStart destination offset
   * @param sourceStart source starting offset
   * @param sourceEnd source exclusive ending offset
   */
  public copyRange(
    source: Uint8Array,
    target: Uint8Array,
    targetStart: number,
    sourceStart: number,
    sourceEnd: number,
  ): number {
    const copy = this.nativeCopy
    if (copy !== null) {
      return copy.call(source, target, targetStart, sourceStart, sourceEnd)
    }

    const slice = source.subarray(sourceStart, sourceEnd)
    const count = Math.min(
      slice.length,
      Math.max(0, target.length - targetStart),
    )
    target.set(slice.subarray(0, count), targetStart)
    return count
  }

  /**
   * Bytes of their own, a Buffer's slice() would share them
   * @param bytes where to copy from
   * @param start first byte
   * @param end one past the last byte
   */
  public static copyOf(
    bytes: Uint8Array,
    start = 0,
    end: number = bytes.length,
  ): Uint8Array {
    return bytes.constructor === Uint8Array
      ? bytes.slice(start, end)
      : new Uint8Array(bytes.subarray(start, end))
  }

  /**
   * Copies bytes between arrays, natively past a few bytes
   * @param source where to copy from
   * @param from start in source
   * @param target where to copy to
   * @param to start in target
   * @param size how many bytes
   */
  public static copyBytes(
    source: Uint8Array,
    from: number,
    target: Uint8Array,
    to: number,
    size: number,
  ): void {
    if (size >= 24) {
      if (from === 0 && size === source.length) {
        target.set(source, to)
        return
      }

      const slow = RuntimeBytesHelper.slowCopyLength
      const isSlow =
        size <= slow && (target.length <= slow || source.length <= slow)
      if (!isSlow) {
        const end = from + size
        const copy = RuntimeBytesHelper.bufferCopy
        if (copy !== null) {
          copy.call(source, target, to, from, end)
          return
        }

        const slice = source.subarray(from, end)
        const count = Math.min(slice.length, Math.max(0, target.length - to))
        target.set(slice.subarray(0, count), to)
        return
      }
    }

    let read = from
    let write = to
    const end = from + size
    while (read < end) target[write++] = source[read++] ?? 0
  }

  /**
   * Encodes bytes as standard base64
   * @param bytes raw bytes
   */
  public toBase64(bytes: Uint8Array): string {
    return Base64Codec.shared.encode(bytes)
  }

  /**
   * Decodes strict standard base64 into bytes
   * @param text base64 string
   */
  public fromBase64(text: string): Uint8Array {
    return Base64Codec.shared.decode(text)
  }

  /**
   * Strict base64 decoder fallback
   * @param text base64 string
   */
  public static decodeBase64Fallback(text: string): Uint8Array {
    return Base64Codec.shared.decodeFallback(text)
  }

  /**
   * Unsigned 32-bit xxHash32 of a UTF-8 string
   * @param input string to hash
   */
  public static xxHash32(input: string): number {
    return XxHash32.shared.hash(input)
  }
}
