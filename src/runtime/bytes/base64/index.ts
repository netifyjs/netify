import { Buffer } from 'node:buffer'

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
 * Standard base64 encoding and strict decoding helpers
 * @class
 */
export class Base64Codec {
  /**
   * Shared singleton instance
   */
  public static readonly shared: Base64Codec = new Base64Codec()

  /**
   * Whitespace stripped before base64 decoding
   */
  private static readonly whitespace: RegExp = /[ \t\n\f\r]/g

  /**
   * Allowed standard base64 characters and trailing padding
   */
  private static readonly pattern: RegExp = /^[A-Za-z0-9+/]+={0,2}$/

  /**
   * Native Uint8Array.fromBase64 helper, or null
   */
  private readonly nativeFromBase64: ((text: string) => Uint8Array) | null

  /**
   * Native Uint8Array.prototype.toBase64 helper, or null
   */
  private readonly nativeToBase64: ((this: Uint8Array) => string) | null

  /**
   * Resolves native Uint8Array base64 helpers once
   */
  private constructor() {
    this.nativeFromBase64 =
      (Uint8Array as unknown as NativeBase64Constructor).fromBase64 ?? null
    this.nativeToBase64 =
      (Uint8Array.prototype as unknown as NativeBase64Prototype).toBase64 ??
      null
  }

  /**
   * Encodes bytes as standard base64
   * @param bytes raw bytes
   */
  public encode(bytes: Uint8Array): string {
    const native = this.nativeToBase64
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
  public decode(text: string): Uint8Array {
    const native = this.nativeFromBase64
    if (native !== null) return native(text)

    return this.decodeFallback(text)
  }

  /**
   * Strict base64 decoder fallback
   * @param text base64 string
   */
  public decodeFallback(text: string): Uint8Array {
    const cleaned = text.replace(Base64Codec.whitespace, '')
    if (cleaned.length === 0) return new Uint8Array(0)

    if (cleaned.length % 4 === 1 || !Base64Codec.pattern.test(cleaned)) {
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
}
