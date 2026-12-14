import { Buffer } from 'node:buffer'

import type { RuntimeBytes } from '../types/index.ts'

/**
 * Native Buffer method for slicing UTF-8 strings
 */
type Utf8SliceMethod = (this: Uint8Array, start: number, end: number) => string

/**
 * Native Buffer method for writing UTF-8 strings
 */
type Utf8WriteMethod = (
  this: Uint8Array,
  text: string,
  offset: number,
  length: number,
) => number

/**
 * Native Buffer method for slicing Latin-1 strings
 */
type Latin1SliceMethod = (
  this: Uint8Array,
  start: number,
  end: number,
) => string

/**
 * Native Buffer method for copying byte ranges
 */
type ByteCopyMethod = (
  this: Uint8Array,
  target: Uint8Array,
  targetStart: number,
  sourceStart: number,
  sourceEnd: number,
) => number

/**
 * Shape of native Buffer prototype helpers
 */
type BufferPrototypeMethods = {
  /**
   * Decodes UTF-8 directly from a byte array
   */
  readonly utf8Slice?: Utf8SliceMethod

  /**
   * Encodes UTF-8 directly into a byte array
   */
  readonly utf8Write?: Utf8WriteMethod

  /**
   * Decodes Latin-1 directly from a byte array
   */
  readonly latin1Slice?: Latin1SliceMethod

  /**
   * Copies bytes natively between arrays
   */
  readonly copy?: ByteCopyMethod
}

/**
 * Shape of TC39 Uint8Array base64 helpers if present
 */
type NativeBase64Constructor = {
  /**
   * Decodes base64 natively
   */
  readonly fromBase64?: (text: string) => Uint8Array
}

/**
 * Shape of TC39 Uint8Array.prototype.toBase64 if present
 */
type NativeBase64Prototype = {
  /**
   * Encodes base64 natively
   */
  readonly toBase64?: (this: Uint8Array) => string
}

/**
 * Byte slice, write, copy, base64 and xxHash32 helpers
 * @class
 */
export class RuntimeBytesHelper implements RuntimeBytes {
  /**
   * Shared singleton instance
   */
  public static readonly shared: RuntimeBytesHelper = new RuntimeBytesHelper()

  /**
   * Native Buffer utf8Slice helper, or null
   */
  private static readonly nativeUtf8Slice: Utf8SliceMethod | null =
    (Buffer.prototype as unknown as BufferPrototypeMethods).utf8Slice ?? null

  /**
   * Native Buffer utf8Write helper, or null
   */
  private static readonly nativeUtf8Write: Utf8WriteMethod | null =
    (Buffer.prototype as unknown as BufferPrototypeMethods).utf8Write ?? null

  /**
   * Native Buffer latin1Slice helper, or null
   */
  private static readonly nativeLatin1Slice: Latin1SliceMethod | null =
    (Buffer.prototype as unknown as BufferPrototypeMethods).latin1Slice ?? null

  /**
   * Native Buffer copy helper, or null
   */
  private static readonly nativeCopy: ByteCopyMethod | null =
    (Buffer.prototype as unknown as BufferPrototypeMethods).copy ?? null

  /**
   * Native Uint8Array.fromBase64 helper, or null
   */
  private static readonly nativeFromBase64:
    ((text: string) => Uint8Array) | null =
    (Uint8Array as unknown as NativeBase64Constructor).fromBase64 ?? null

  /**
   * Native Uint8Array.prototype.toBase64 helper, or null
   */
  private static readonly nativeToBase64:
    ((this: Uint8Array) => string) | null =
    (Uint8Array.prototype as unknown as NativeBase64Prototype).toBase64 ?? null

  /**
   * Whitespace stripped before base64 decoding
   */
  private static readonly base64Whitespace: RegExp = /[ \t\n\f\r]/g

  /**
   * Allowed standard base64 characters and trailing padding
   */
  private static readonly base64Pattern: RegExp = /^[A-Za-z0-9+/]+={0,2}$/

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
   * Reusable UTF-8 decoder for fallback environments
   */
  private static readonly decoder: TextDecoder = new TextDecoder('utf-8')

  /**
   * Reusable UTF-8 encoder for fallback environments
   */
  private static readonly encoder: TextEncoder = new TextEncoder()

  /**
   * Creates a byte helper instance
   */
  public constructor() {
    return
  }

  /**
   * Decodes a UTF-8 range from a byte array
   * @param bytes source array
   * @param start starting offset
   * @param end exclusive ending offset
   */
  public utf8Slice(bytes: Uint8Array, start: number, end: number): string {
    const slice = RuntimeBytesHelper.nativeUtf8Slice
    if (slice !== null) return slice.call(bytes, start, end)

    return RuntimeBytesHelper.decoder.decode(bytes.subarray(start, end))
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
    const write = RuntimeBytesHelper.nativeUtf8Write
    if (write !== null) return write.call(target, text, offset, length)

    const result = RuntimeBytesHelper.encoder.encodeInto(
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
    const slice = RuntimeBytesHelper.nativeLatin1Slice
    if (slice !== null) return slice.call(bytes, start, end)

    return Buffer.from(
      bytes.buffer,
      bytes.byteOffset + start,
      end - start,
    ).toString('latin1')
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
    const copy = RuntimeBytesHelper.nativeCopy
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
   * Encodes bytes as standard base64
   * @param bytes raw bytes
   */
  public toBase64(bytes: Uint8Array): string {
    const native = RuntimeBytesHelper.nativeToBase64
    if (native !== null) return native.call(bytes)

    return Buffer.from(
      bytes.buffer,
      bytes.byteOffset,
      bytes.byteLength,
    ).toString('base64')
  }

  /**
   * Decodes strict standard base64 into bytes
   * @param text base64 string
   */
  public fromBase64(text: string): Uint8Array {
    const native = RuntimeBytesHelper.nativeFromBase64
    if (native !== null) return native(text)

    return RuntimeBytesHelper.decodeBase64Fallback(text)
  }

  /**
   * Strict base64 decoder fallback
   * @param text base64 string
   */
  public static decodeBase64Fallback(text: string): Uint8Array {
    const cleaned = text.replace(RuntimeBytesHelper.base64Whitespace, '')
    if (cleaned.length === 0) return new Uint8Array(0)

    if (
      cleaned.length % 4 === 1 ||
      !RuntimeBytesHelper.base64Pattern.test(cleaned)
    ) {
      throw new SyntaxError('Base64 string is invalid')
    }

    if (cleaned.endsWith('=') && cleaned.length % 4 !== 0) {
      throw new SyntaxError('Base64 padding is invalid')
    }

    const decoded = Buffer.from(cleaned, 'base64')
    return new Uint8Array(
      decoded.buffer,
      decoded.byteOffset,
      decoded.byteLength,
    )
  }

  /**
   * Unsigned 32-bit xxHash32 of a UTF-8 string
   * @param input string to hash
   */
  public static xxHash32(input: string): number {
    const length = input.length
    const prime1 = RuntimeBytesHelper.prime1
    const prime2 = RuntimeBytesHelper.prime2
    const prime3 = RuntimeBytesHelper.prime3
    const prime4 = RuntimeBytesHelper.prime4
    const prime5 = RuntimeBytesHelper.prime5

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
          return RuntimeBytesHelper.xxHash32Bytes(Buffer.from(input, 'utf8'))
        }

        lane1 = RuntimeBytesHelper.round(
          lane1,
          byte0 | (byte1 << 8) | (byte2 << 16) | (byte3 << 24),
        )
        lane2 = RuntimeBytesHelper.round(
          lane2,
          byte4 | (byte5 << 8) | (byte6 << 16) | (byte7 << 24),
        )
        lane3 = RuntimeBytesHelper.round(
          lane3,
          byte8 | (byte9 << 8) | (byte10 << 16) | (byte11 << 24),
        )
        lane4 = RuntimeBytesHelper.round(
          lane4,
          byte12 | (byte13 << 8) | (byte14 << 16) | (byte15 << 24),
        )
        offset += 16
      }

      hash =
        (RuntimeBytesHelper.rotateLeft(lane1, 1) +
          RuntimeBytesHelper.rotateLeft(lane2, 7) +
          RuntimeBytesHelper.rotateLeft(lane3, 12) +
          RuntimeBytesHelper.rotateLeft(lane4, 18)) |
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
        return RuntimeBytesHelper.xxHash32Bytes(Buffer.from(input, 'utf8'))
      }

      const lane = byte0 | (byte1 << 8) | (byte2 << 16) | (byte3 << 24)
      hash = Math.imul(
        RuntimeBytesHelper.rotateLeft((hash + Math.imul(lane, prime3)) | 0, 17),
        prime4,
      )
      offset += 4
    }

    while (offset < length) {
      const byte = input.charCodeAt(offset)
      if (byte >= 0x80) {
        return RuntimeBytesHelper.xxHash32Bytes(Buffer.from(input, 'utf8'))
      }

      hash = Math.imul(
        RuntimeBytesHelper.rotateLeft((hash + Math.imul(byte, prime5)) | 0, 11),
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
  private static xxHash32Bytes(bytes: Uint8Array): number {
    const length = bytes.length
    const prime1 = RuntimeBytesHelper.prime1
    const prime2 = RuntimeBytesHelper.prime2
    const prime3 = RuntimeBytesHelper.prime3
    const prime4 = RuntimeBytesHelper.prime4
    const prime5 = RuntimeBytesHelper.prime5

    let offset = 0
    let hash: number

    if (length >= 16) {
      let lane1 = (prime1 + prime2) | 0
      let lane2 = prime2 | 0
      let lane3 = 0
      let lane4 = -prime1 | 0
      const limit = length - 16

      while (offset <= limit) {
        lane1 = RuntimeBytesHelper.round(
          lane1,
          RuntimeBytesHelper.readUint32Le(bytes, offset),
        )
        lane2 = RuntimeBytesHelper.round(
          lane2,
          RuntimeBytesHelper.readUint32Le(bytes, offset + 4),
        )
        lane3 = RuntimeBytesHelper.round(
          lane3,
          RuntimeBytesHelper.readUint32Le(bytes, offset + 8),
        )
        lane4 = RuntimeBytesHelper.round(
          lane4,
          RuntimeBytesHelper.readUint32Le(bytes, offset + 12),
        )
        offset += 16
      }

      hash =
        (RuntimeBytesHelper.rotateLeft(lane1, 1) +
          RuntimeBytesHelper.rotateLeft(lane2, 7) +
          RuntimeBytesHelper.rotateLeft(lane3, 12) +
          RuntimeBytesHelper.rotateLeft(lane4, 18)) |
        0
    } else {
      hash = prime5 | 0
    }

    hash = (hash + length) | 0

    while (offset <= length - 4) {
      const lane = RuntimeBytesHelper.readUint32Le(bytes, offset)
      hash = Math.imul(
        RuntimeBytesHelper.rotateLeft((hash + Math.imul(lane, prime3)) | 0, 17),
        prime4,
      )
      offset += 4
    }

    while (offset < length) {
      const byte = bytes[offset] ?? 0
      hash = Math.imul(
        RuntimeBytesHelper.rotateLeft((hash + Math.imul(byte, prime5)) | 0, 11),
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
  private static readUint32Le(bytes: Uint8Array, offset: number): number {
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
  private static round(accumulator: number, input: number): number {
    const mixed =
      (accumulator + Math.imul(input, RuntimeBytesHelper.prime2)) | 0
    return Math.imul(
      RuntimeBytesHelper.rotateLeft(mixed, 13),
      RuntimeBytesHelper.prime1,
    )
  }

  /**
   * Rotates a 32-bit integer left by bits positions
   * @param value integer to rotate
   * @param bits rotation count
   */
  private static rotateLeft(value: number, bits: number): number {
    return (value << bits) | (value >>> (32 - bits))
  }
}
