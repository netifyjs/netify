import { Buffer } from 'node:buffer'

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
 * Native Buffer method for writing Latin-1 strings
 */
type Latin1WriteMethod = (
  this: Uint8Array,
  text: string,
  offset: number,
  length: number,
) => number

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
   * Encodes Latin-1 directly into a byte array
   */
  readonly latin1Write?: Latin1WriteMethod

  /**
   * Copies bytes natively between arrays
   */
  readonly copy?: ByteCopyMethod
}

/**
 * One-time lookup for native Buffer prototype byte helpers
 * @class
 */
export class NativeBytes {
  /**
   * Shared lookup instance
   */
  public static readonly shared: NativeBytes = new NativeBytes()

  /**
   * Native Buffer utf8Slice helper, or null
   */
  public readonly utf8Slice: Utf8SliceMethod | null

  /**
   * Native Buffer utf8Write helper, or null
   */
  public readonly utf8Write: Utf8WriteMethod | null

  /**
   * Native Buffer latin1Slice helper, or null
   */
  public readonly latin1Slice: Latin1SliceMethod | null

  /**
   * Native Buffer latin1Write helper, or null
   */
  public readonly latin1Write: Latin1WriteMethod | null

  /**
   * Native Buffer copy helper, or null
   */
  public readonly copy: ByteCopyMethod | null

  /**
   * Longest array the native copy is slow on, or 0
   */
  public readonly slowCopyLength: number

  /**
   * Resolves native Buffer helpers once
   */
  private constructor() {
    const methods = Buffer.prototype as unknown as BufferPrototypeMethods
    this.utf8Slice = methods.utf8Slice ?? null
    this.utf8Write = methods.utf8Write ?? null
    this.latin1Slice = methods.latin1Slice ?? null
    this.latin1Write = methods.latin1Write ?? null
    this.copy = methods.copy ?? null
    this.slowCopyLength = NativeBytes.slowLength()
  }

  /**
   * Longest array V8 keeps on its own heap, or 0 where copying it is quick
   */
  private static slowLength(): number {
    const versions: Readonly<Record<string, string | undefined>> =
      process.versions
    if (versions['bun'] !== undefined) return 0

    return Number.parseInt(versions['node'] ?? '', 10) >= 24 ? 64 : 0
  }
}
