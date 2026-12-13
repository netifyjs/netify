import { Buffer } from 'node:buffer'

import type { ByteBufPool } from './pool/index.ts'

/**
 * Network order is big, which is the default everywhere here
 */
export type Endian = 'big' | 'little'

/**
 * Reads UTF-8 out of part of a byte array
 */
type Utf8Slice = (this: Uint8Array, start: number, end: number) => string

/**
 * Writes UTF-8 into part of a byte array
 */
type Utf8Write = (
  this: Uint8Array,
  text: string,
  offset: number,
  length: number,
) => number

/**
 * Copies bytes from one byte array into another
 */
type ByteCopy = (
  this: Uint8Array,
  target: Uint8Array,
  targetStart: number,
  sourceStart: number,
  sourceEnd: number,
) => number

/**
 * Something that lends out its native byte methods
 */
type BufferMethods = {
  /**
   * Decodes a UTF-8 range from any byte array
   */
  readonly utf8Slice: Utf8Slice

  /**
   * Encodes UTF-8 directly into any byte array
   */
  readonly utf8Write: Utf8Write

  /**
   * Copies a byte range into another array
   */
  readonly copy: ByteCopy
}

/**
 * Growable byte buffer with separate read and write positions, modelled on Netty's
 * @class
 */
export class ByteBuf {
  /**
   * Default starting size for allocate
   */
  public static readonly defaultCapacity: number = 256

  /**
   * Shared backing for pooled buffers that hold nothing yet
   */
  private static readonly empty: Uint8Array = new Uint8Array(0)

  /**
   * Stands in for the bytes of a released frame and throws on any use
   */
  private static readonly released: Uint8Array = new Proxy<Uint8Array>(
    new Uint8Array(0),
    {
      /**
       * Every lookup is a use after release
       */
      get: (): never => {
        throw new Error('Frame was released')
      },
    },
  )

  /**
   * Released frames throw on use instead of being reused, set by NETIFY_DEBUG_FRAMES
   */
  public static debugFrames: boolean = Bun.env['NETIFY_DEBUG_FRAMES'] === '1'

  /**
   * Largest a buffer can grow by default, 64 MiB, pass more to allocate if you need it
   */
  public static readonly defaultMaxCapacity: number = 64 * 1024 * 1024

  /**
   * Longest shared-array search done by hand
   */
  private static readonly scanAt: number = 64

  /**
   * Minimum trailing slack allowed for a direct native byte search
   */
  private static readonly indexWindow: number = 4096

  /**
   * Skips redundant bounds validation inside pre-validated builders
   */
  private static trusted = false

  /**
   * Reads UTF-8 out of part of any byte array
   */
  private static readonly utf8Slice: Utf8Slice = (
    Buffer.prototype as unknown as BufferMethods
  ).utf8Slice

  /**
   * Writes UTF-8 into part of any byte array
   */
  private static readonly utf8Write: Utf8Write = (
    Buffer.prototype as unknown as BufferMethods
  ).utf8Write

  /**
   * Copies byte ranges natively across any Uint8Array
   */
  private static readonly copyRange: ByteCopy = (
    Buffer.prototype as unknown as BufferMethods
  ).copy

  /**
   * Underlying bytes, swapped for a bigger array on growth
   */
  private storage: Uint8Array

  /**
   * Built lazily for the 64 bit and float accessors, dropped on grow
   */
  private view: DataView | null

  /**
   * Next byte a read will return
   */
  private readerPosition: number

  /**
   * Next byte a write will fill, everything before it is data
   */
  private writerPosition: number

  /**
   * Saved by markReaderIndex so a decoder can rewind
   */
  private markedReaderPosition: number

  /**
   * Hard cap on growth
   */
  private limit: number

  /**
   * Where this buffer starts in storage, above 0 for slices
   */
  private base: number

  /**
   * Where this buffer ends in storage
   */
  private end: number

  /**
   * Reference count, it goes back to its pool at zero
   */
  private refs: number

  /**
   * Pool it came from, or null
   */
  private home: ByteBufPool | null

  /**
   * Prefer allocate, wrap or fromString, this one's mostly for internal use
   * @param storage bytes to sit on top of, not copied
   * @param writerIndex how many of those bytes are already data
   * @param maxCapacity how far it may grow
   * @param base where it starts in storage, 0 unless it's a slice
   * @param end where it ends in storage, the end of storage unless it's a slice
   */
  public constructor(
    storage: Uint8Array,
    writerIndex: number,
    maxCapacity: number,
    base = 0,
    end: number = storage.length,
  ) {
    if (ByteBuf.trusted) {
      ByteBuf.trusted = false
    } else {
      ByteBuf.check(storage, writerIndex, maxCapacity, base, end)
    }

    this.storage = storage
    this.view = null
    this.readerPosition = 0
    this.writerPosition = writerIndex
    this.markedReaderPosition = 0
    this.limit = maxCapacity
    this.base = base
    this.end = end
    this.refs = 1
    this.home = null
  }

  /**
   * Builds a buffer from arguments that are already validated
   * @param storage bytes to sit on top of
   * @param writerIndex readable byte count
   * @param maxCapacity growth cap
   * @param base start in storage
   * @param end end in storage
   */
  private static create(
    storage: Uint8Array,
    writerIndex: number,
    maxCapacity: number,
    base: number,
    end: number,
  ): ByteBuf {
    ByteBuf.trusted = true
    return new ByteBuf(storage, writerIndex, maxCapacity, base, end)
  }

  /**
   * Empty buffer that belongs to a pool, for sliceInto to fill
   * @param pool where release hands it back
   */
  public static forPool(pool: ByteBufPool): ByteBuf {
    const buffer = ByteBuf.create(ByteBuf.empty, 0, 0, 0, 0)

    buffer.home = pool
    buffer.refs = 0
    return buffer
  }

  /**
   * How many owners it has
   */
  public get refCnt(): number {
    return this.refs
  }

  /**
   * Whether release hands it back to a pool
   */
  public get pooled(): boolean {
    return this.home !== null
  }

  /**
   * Whether its backing array may be overwritten after release
   */
  public get sharesBacking(): boolean {
    return this.home !== null && !this.home.isDiscard
  }

  /**
   * Adds an owner, so it isn't reused while you hold it
   */
  public retain(): this {
    if (this.refs <= 0 && this.home !== null) {
      throw new Error('Frame was released')
    }

    this.refs += 1
    return this
  }

  /**
   * Drops an owner and goes back to its pool at zero, true if that was the last
   */
  public release(): boolean {
    if (this.refs <= 0) return false
    this.refs -= 1
    if (this.refs > 0) return false

    const home = this.home
    if (home === null) return true
    if (ByteBuf.debugFrames) {
      this.storage = ByteBuf.released
      this.view = null
    } else if (!home.isDiscard) {
      this.clearBacking()
      home.give(this)
    }

    return true
  }

  /**
   * Drops references to backing bytes and resets indices
   */
  public clearBacking(): void {
    this.storage = ByteBuf.empty
    this.view = null
    this.readerPosition = 0
    this.writerPosition = 0
    this.markedReaderPosition = 0
    this.base = 0
    this.end = 0
  }

  /**
   * Drops one owner without returning the buffer to its pool, true if it can be reused directly
   */
  public releaseInline(): boolean {
    if (this.home === null || this.refs <= 0) return false
    this.refs -= 1
    if (this.refs > 0) return false

    if (ByteBuf.debugFrames) {
      this.storage = ByteBuf.released
      this.view = null
      return false
    }

    return true
  }

  /**
   * Leaves its pool for good, so nothing can reuse it
   */
  public detach(): this {
    this.home = null
    return this
  }

  /**
   * Fresh, empty buffer that grows as you write
   * @param capacity bytes to start with
   * @param maxCapacity growth cap
   */
  public static allocate(
    capacity: number = ByteBuf.defaultCapacity,
    maxCapacity: number = ByteBuf.defaultMaxCapacity,
  ): ByteBuf {
    if (
      (capacity | 0) !== capacity ||
      capacity < 0 ||
      (maxCapacity | 0) !== maxCapacity ||
      maxCapacity < capacity
    ) {
      return new ByteBuf(new Uint8Array(capacity), 0, maxCapacity)
    }

    return ByteBuf.create(new Uint8Array(capacity), 0, maxCapacity, 0, capacity)
  }

  /**
   * Zero-copy, so changes to the array show up in the buffer and back
   * @param bytes all of it counts as readable
   */
  public static wrap(bytes: Uint8Array): ByteBuf {
    const length = bytes.length
    if (length > ByteBuf.defaultMaxCapacity) {
      throw new RangeError('Capacity is exceeded')
    }

    return ByteBuf.create(bytes, length, ByteBuf.defaultMaxCapacity, 0, length)
  }

  /**
   * Like wrap, but points an existing buffer at the bytes instead of making one
   * @param bytes all of it counts as readable
   * @param target the buffer to reuse
   * @param maxCapacity growth cap, defaulting to bytes.length
   */
  public static wrapInto(
    bytes: Uint8Array,
    target: ByteBuf,
    maxCapacity: number = bytes.length,
  ): ByteBuf {
    target.storage = bytes
    target.view = null
    target.readerPosition = 0
    target.writerPosition = bytes.length
    target.markedReaderPosition = 0
    target.limit = Math.max(bytes.length, maxCapacity)
    target.base = 0
    target.end = bytes.length
    target.refs = 1
    return target
  }

  /**
   * UTF-8 encodes the string into a new buffer
   * @param value text to encode
   */
  public static fromString(value: string): ByteBuf {
    const length = value.length
    if (length === 0) return ByteBuf.wrap(ByteBuf.empty)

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

      if (ascii) return ByteBuf.wrap(bytes)
    }

    const size = Buffer.byteLength(value, 'utf8')
    const bytes = new Uint8Array(size)
    ByteBuf.utf8Write.call(bytes, value, 0, size)
    return ByteBuf.wrap(bytes)
  }

  /**
   * Throws if the constructor's arguments don't fit
   * @param storage the bytes
   * @param writerIndex how many are data
   * @param maxCapacity growth cap
   * @param base start in storage
   * @param end end in storage
   */
  private static check(
    storage: Uint8Array,
    writerIndex: number,
    maxCapacity: number,
    base: number,
    end: number,
  ): void {
    const size = end - base
    if (
      writerIndex === size &&
      (base | 0) === base &&
      (end | 0) === end &&
      base >= 0 &&
      size >= 0 &&
      end <= storage.length &&
      maxCapacity >= size &&
      (maxCapacity | 0) === maxCapacity
    ) {
      return
    }

    if (
      !Number.isInteger(base) ||
      !Number.isInteger(end) ||
      !Number.isInteger(maxCapacity) ||
      base < 0 ||
      end < base ||
      end > storage.length
    ) {
      throw new RangeError('Index is out of range')
    }

    const reason = ByteBuf.refusal(writerIndex, 0, 0, size)
    if (reason !== null) throw new RangeError(reason)
    if (maxCapacity < size) throw new RangeError('Capacity is exceeded')
  }

  /**
   * Error text if the range isn't integral or falls outside the bounds, or null
   * @param index where the range starts
   * @param size how long it is
   * @param lower smallest start allowed
   * @param upper end can't go past this
   */
  private static refusal(
    index: number,
    size: number,
    lower: number,
    upper: number,
  ): string | null {
    if (!Number.isInteger(index) || !Number.isInteger(size)) {
      return 'Index is not an integer'
    }

    if (size < 0) return 'Size is negative'
    if (index < lower || index + size > upper) return 'Index is out of range'

    return null
  }

  /**
   * DataView over exactly the array's slice of its ArrayBuffer
   * @param bytes the array to view
   */
  private static viewOf(bytes: Uint8Array): DataView {
    return new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength)
  }

  /**
   * The backing bytes, like Netty's array(), index 0 of this buffer sits at arrayOffset
   */
  public get array(): Uint8Array {
    return this.storage
  }

  /**
   * Where index 0 of this buffer sits in array
   */
  public get arrayOffset(): number {
    return this.base
  }

  /**
   * Where the next read starts
   */
  public get readerIndex(): number {
    return this.readerPosition
  }

  /**
   * Can't go past writerIndex
   * @param value new read position
   */
  public set readerIndex(value: number) {
    if ((value | 0) !== value || value < 0 || value > this.writerPosition) {
      const reason = ByteBuf.refusal(value, 0, 0, this.writerPosition)
      if (reason !== null) throw new RangeError(reason)
    }

    this.readerPosition = value
  }

  /**
   * Moves readerIndex without bounds checks for pre-validated callers
   * @param index new read position
   */
  public setReaderIndexUnchecked(index: number): void {
    this.readerPosition = index
  }

  /**
   * Where the next write lands
   */
  public get writerIndex(): number {
    return this.writerPosition
  }

  /**
   * Has to stay between readerIndex and capacity, so it won't grow the buffer
   * @param value new write position
   */
  public set writerIndex(value: number) {
    const capacity = this.end - this.base
    if (
      (value | 0) !== value ||
      value < this.readerPosition ||
      value > capacity
    ) {
      const reason = ByteBuf.refusal(value, 0, this.readerPosition, capacity)
      if (reason !== null) throw new RangeError(reason)
    }

    this.writerPosition = value
  }

  /**
   * Size of the backing array right now
   */
  public get capacity(): number {
    return this.end - this.base
  }

  /**
   * How big ensureWritable will let it get
   */
  public get maxCapacity(): number {
    return this.limit
  }

  /**
   * Bytes between readerIndex and writerIndex
   */
  public get readableBytes(): number {
    return this.writerPosition - this.readerPosition
  }

  /**
   * Room left before a write has to grow the array
   */
  public get writableBytes(): number {
    return this.end - this.base - this.writerPosition
  }

  /**
   * Quick check before a read so decoders can wait for more data
   * @param size bytes you need
   */
  public isReadable(size = 1): boolean {
    return this.readableBytes >= size
  }

  /**
   * Grows the array by at least double, throwing past maxCapacity
   * @param size bytes about to be written
   */
  public ensureWritable(size: number): this {
    if ((size | 0) !== size || size < 0) {
      if (!Number.isInteger(size) || size < 0) {
        throw new RangeError('Index is out of range')
      }
    }

    const required = this.writerPosition + size
    const current = this.end - this.base
    if (required <= current) return this
    if (required > this.limit) throw new RangeError('Capacity is exceeded')

    const capacity = Math.min(
      this.limit,
      Math.max(required, current * 2, ByteBuf.defaultCapacity),
    )
    const storage = new Uint8Array(capacity)
    if (this.writerPosition > 0) {
      ByteBuf.copyBytes(
        this.storage,
        this.base,
        storage,
        0,
        this.writerPosition,
      )
    }

    this.storage = storage
    this.view = null
    this.base = 0
    this.end = capacity
    return this
  }

  /**
   * Rewinds everything to zero, the bytes themselves stay put
   */
  public clear(): this {
    this.readerPosition = 0
    this.writerPosition = 0
    this.markedReaderPosition = 0
    return this
  }

  /**
   * Bookmark the read position, pair it with resetReaderIndex
   */
  public markReaderIndex(): this {
    this.markedReaderPosition = this.readerPosition
    return this
  }

  /**
   * Back to wherever markReaderIndex left it
   */
  public resetReaderIndex(): this {
    this.readerIndex = this.markedReaderPosition
    return this
  }

  /**
   * Like a read that throws the bytes away
   * @param size how far to move, can't pass writerIndex
   */
  public skipBytes(size: number): this {
    this.advanceReader(size)
    return this
  }

  /**
   * Shifts unread data down to index 0 to free up room at the end
   */
  public discardReadBytes(): this {
    if (this.readerPosition === 0) return this

    const base = this.base
    this.storage.copyWithin(
      base,
      base + this.readerPosition,
      base + this.writerPosition,
    )
    this.writerPosition -= this.readerPosition
    this.markedReaderPosition = Math.max(
      0,
      this.markedReaderPosition - this.readerPosition,
    )
    this.readerPosition = 0
    return this
  }

  /**
   * Doesn't move readerIndex, same for every get
   * @param index absolute offset into the buffer
   */
  public getInt8(index: number): number {
    return ((this.storage[this.checkIndex(index, 1)] ?? 0) << 24) >> 24
  }

  /**
   * Single byte, 0 to 255
   * @param index absolute offset
   */
  public getUint8(index: number): number {
    return this.storage[this.checkIndex(index, 1)] ?? 0
  }

  /**
   * Two bytes, sign-extended
   * @param index absolute offset
   * @param endian byte order, big unless told otherwise
   */
  public getInt16(index: number, endian: Endian = 'big'): number {
    return (this.getUint16(index, endian) << 16) >> 16
  }

  /**
   * Two bytes, 0 to 65535
   * @param index absolute offset
   * @param endian byte order, big by default
   */
  public getUint16(index: number, endian: Endian = 'big'): number {
    return this.loadUint16(this.checkIndex(index, 2), endian)
  }

  /**
   * Three bytes, handy for some length prefixes
   * @param index absolute offset
   * @param endian big or little
   */
  public getUint24(index: number, endian: Endian = 'big'): number {
    return this.loadUint24(this.checkIndex(index, 3), endian)
  }

  /**
   * Four bytes, sign included
   * @param index absolute offset
   * @param endian big by default
   */
  public getInt32(index: number, endian: Endian = 'big'): number {
    return this.getUint32(index, endian) | 0
  }

  /**
   * Four bytes, always comes back positive
   * @param index absolute offset
   * @param endian big or little
   */
  public getUint32(index: number, endian: Endian = 'big'): number {
    return this.loadUint32(this.checkIndex(index, 4), endian)
  }

  /**
   * Eight bytes as a bigint since numbers can't hold it
   * @param index absolute offset
   * @param endian big by default
   */
  public getInt64(index: number, endian: Endian = 'big'): bigint {
    return this.data.getBigInt64(this.checkIndex(index, 8), endian === 'little')
  }

  /**
   * Eight bytes as an unsigned bigint
   * @param index absolute offset
   * @param endian big or little
   */
  public getUint64(index: number, endian: Endian = 'big'): bigint {
    return this.data.getBigUint64(
      this.checkIndex(index, 8),
      endian === 'little',
    )
  }

  /**
   * IEEE single precision
   * @param index absolute offset
   * @param endian big by default
   */
  public getFloat32(index: number, endian: Endian = 'big'): number {
    return this.data.getFloat32(this.checkIndex(index, 4), endian === 'little')
  }

  /**
   * IEEE double precision
   * @param index absolute offset
   * @param endian big or little
   */
  public getFloat64(index: number, endian: Endian = 'big'): number {
    return this.data.getFloat64(this.checkIndex(index, 8), endian === 'little')
  }

  /**
   * Overwrites in place without moving writerIndex, same for every set
   * @param index absolute offset
   * @param value low 8 bits are kept
   */
  public setInt8(index: number, value: number): this {
    this.storage[this.checkIndex(index, 1)] = value & 0xff
    return this
  }

  /**
   * Same bytes as setInt8, kept for symmetry
   * @param index absolute offset
   * @param value low 8 bits are kept
   */
  public setUint8(index: number, value: number): this {
    this.storage[this.checkIndex(index, 1)] = value & 0xff
    return this
  }

  /**
   * Bit pattern matches the unsigned one, so it delegates
   * @param index absolute offset
   * @param value low 16 bits are kept
   * @param endian big by default
   */
  public setInt16(index: number, value: number, endian: Endian = 'big'): this {
    return this.setUint16(index, value, endian)
  }

  /**
   * Two bytes in place
   * @param index absolute offset
   * @param value low 16 bits are kept
   * @param endian big or little
   */
  public setUint16(index: number, value: number, endian: Endian = 'big'): this {
    this.storeUint16(this.checkIndex(index, 2), value, endian)
    return this
  }

  /**
   * Three bytes in place
   * @param index absolute offset
   * @param value low 24 bits are kept
   * @param endian big by default
   */
  public setUint24(index: number, value: number, endian: Endian = 'big'): this {
    this.storeUint24(this.checkIndex(index, 3), value, endian)
    return this
  }

  /**
   * Delegates to setUint32, the bits are the same
   * @param index absolute offset
   * @param value anything that fits in 32 bits
   * @param endian big or little
   */
  public setInt32(index: number, value: number, endian: Endian = 'big'): this {
    return this.setUint32(index, value, endian)
  }

  /**
   * Four bytes in place
   * @param index absolute offset
   * @param value low 32 bits are kept
   * @param endian big by default
   */
  public setUint32(index: number, value: number, endian: Endian = 'big'): this {
    this.storeUint32(this.checkIndex(index, 4), value, endian)
    return this
  }

  /**
   * Eight bytes in place from a bigint
   * @param index absolute offset
   * @param value signed bigint
   * @param endian big or little
   */
  public setInt64(index: number, value: bigint, endian: Endian = 'big'): this {
    this.data.setBigInt64(this.checkIndex(index, 8), value, endian === 'little')
    return this
  }

  /**
   * Eight bytes in place, unsigned
   * @param index absolute offset
   * @param value non-negative bigint
   * @param endian big by default
   */
  public setUint64(index: number, value: bigint, endian: Endian = 'big'): this {
    this.data.setBigUint64(
      this.checkIndex(index, 8),
      value,
      endian === 'little',
    )
    return this
  }

  /**
   * Stores a single, so expect some precision loss
   * @param index absolute offset
   * @param value number to store
   * @param endian big or little
   */
  public setFloat32(
    index: number,
    value: number,
    endian: Endian = 'big',
  ): this {
    this.data.setFloat32(this.checkIndex(index, 4), value, endian === 'little')
    return this
  }

  /**
   * Stores a full double
   * @param index absolute offset
   * @param value number to store
   * @param endian big by default
   */
  public setFloat64(
    index: number,
    value: number,
    endian: Endian = 'big',
  ): this {
    this.data.setFloat64(this.checkIndex(index, 8), value, endian === 'little')
    return this
  }

  /**
   * Takes one byte and moves on, throws if nothing's readable
   */
  public readInt8(): number {
    return ((this.storage[this.base + this.advanceReader(1)] ?? 0) << 24) >> 24
  }

  /**
   * Takes one unsigned byte and moves on
   */
  public readUint8(): number {
    return this.storage[this.base + this.advanceReader(1)] ?? 0
  }

  /**
   * Signed short, reader moves 2
   * @param endian big by default
   */
  public readInt16(endian: Endian = 'big'): number {
    const start = this.base + this.advanceReader(2)

    return (this.loadUint16(start, endian) << 16) >> 16
  }

  /**
   * Unsigned short, reader moves 2
   * @param endian big or little
   */
  public readUint16(endian: Endian = 'big'): number {
    return this.loadUint16(this.base + this.advanceReader(2), endian)
  }

  /**
   * Unsigned 24 bit, reader moves 3
   * @param endian big by default
   */
  public readUint24(endian: Endian = 'big'): number {
    return this.loadUint24(this.base + this.advanceReader(3), endian)
  }

  /**
   * Signed int, reader moves 4
   * @param endian big or little
   */
  public readInt32(endian: Endian = 'big'): number {
    return this.loadUint32(this.base + this.advanceReader(4), endian) | 0
  }

  /**
   * Unsigned int, reader moves 4
   * @param endian big by default
   */
  public readUint32(endian: Endian = 'big'): number {
    return this.loadUint32(this.base + this.advanceReader(4), endian)
  }

  /**
   * Signed bigint, reader moves 8
   * @param endian big or little
   */
  public readInt64(endian: Endian = 'big'): bigint {
    const start = this.base + this.advanceReader(8)

    return this.data.getBigInt64(start, endian === 'little')
  }

  /**
   * Unsigned bigint, reader moves 8
   * @param endian big by default
   */
  public readUint64(endian: Endian = 'big'): bigint {
    const start = this.base + this.advanceReader(8)

    return this.data.getBigUint64(start, endian === 'little')
  }

  /**
   * Single precision, reader moves 4
   * @param endian big or little
   */
  public readFloat32(endian: Endian = 'big'): number {
    const start = this.base + this.advanceReader(4)

    return this.data.getFloat32(start, endian === 'little')
  }

  /**
   * Double precision, reader moves 8
   * @param endian big by default
   */
  public readFloat64(endian: Endian = 'big'): number {
    const start = this.base + this.advanceReader(8)

    return this.data.getFloat64(start, endian === 'little')
  }

  /**
   * Copies, so the result is safe to keep after the buffer changes
   * @param size how many bytes to take
   */
  public readBytes(size: number): Uint8Array {
    const start = this.base + this.advanceReader(size)
    if (size > ByteBuf.smallCopy) return this.storage.slice(start, start + size)

    const bytes = new Uint8Array(size)
    ByteBuf.copyBytes(this.storage, start, bytes, 0, size)
    return bytes
  }

  /**
   * Like slice, but points an existing buffer at the bytes instead of making one
   * @param index where it starts, from the start of this buffer
   * @param size how many bytes to take
   * @param target the buffer to reuse
   */
  public sliceInto(index: number, size: number, target: ByteBuf): ByteBuf {
    const start = this.checkIndex(index, size)

    target.storage = this.storage
    target.view = null
    target.readerPosition = 0
    target.writerPosition = size
    target.markedReaderPosition = 0
    target.limit = size
    target.base = start
    target.end = start + size
    target.refs = 1
    return target
  }

  /**
   * Points this buffer at a validated range of storage without bounds checks
   * @param storage backing byte array
   * @param start absolute offset in storage
   * @param size readable byte count
   */
  public rebindSlice(storage: Uint8Array, start: number, size: number): void {
    this.storage = storage
    this.view = null
    this.readerPosition = 0
    this.writerPosition = size
    this.markedReaderPosition = 0
    this.limit = size
    this.base = start
    this.end = start + size
    this.refs = 1
  }

  /**
   * No copy and the reader stays put, the slice shares memory
   * @param index where it starts, from the start of this buffer
   * @param size how many bytes to take
   */
  public slice(index: number, size: number): ByteBuf {
    const start = this.checkIndex(index, size)

    return ByteBuf.create(this.storage, size, size, start, start + size)
  }

  /**
   * No copy, the slice shares memory and is capped at its own size
   * @param size how many bytes to take
   */
  public readSlice(size: number): ByteBuf {
    const start = this.base + this.advanceReader(size)

    return ByteBuf.create(this.storage, size, size, start, start + size)
  }

  /**
   * Writes a non-negative integer in as few bytes as it needs, LEB128 style
   * @param value any safe integer from 0 up
   */
  public writeVarUint(value: number): this {
    if (!Number.isSafeInteger(value) || value < 0) {
      throw new RangeError('Value is out of range')
    }

    this.ensureWritable(ByteBuf.varUintSize(value))
    const storage = this.storage
    const base = this.base
    let index = base + this.writerPosition
    let rest = value
    while (rest >= 0x80000000) {
      storage[index++] = (rest % 0x80) | 0x80
      rest = Math.floor(rest / 0x80)
    }

    while (rest >= 0x80) {
      storage[index++] = (rest & 0x7f) | 0x80
      rest >>>= 7
    }

    storage[index++] = rest
    this.writerPosition = index - base
    return this
  }

  /**
   * Reads a non-negative integer written by writeVarUint
   */
  public readVarUint(): number {
    const storage = this.storage
    const base = this.base
    const end = base + this.writerPosition
    let index = base + this.readerPosition
    let value = 0
    let scale = 1

    for (let count = 0; count < 8; count++) {
      if (index >= end) throw new RangeError('Index is out of range')
      const byte = storage[index++] ?? 0
      if (count === 7 && byte > 0x0f && byte < 0x80) {
        throw new RangeError('Varint is too large')
      }

      value += (byte & 0x7f) * scale
      if (byte < 0x80) {
        this.readerPosition = index - base
        return value
      }

      scale *= 0x80
    }

    throw new RangeError('Varint is too long')
  }

  /**
   * Bytes a varint takes for this value
   * @param value a non-negative safe integer
   */
  private static varUintSize(value: number): number {
    if (value < 0x80) return 1
    if (value < 0x4000) return 2
    if (value < 0x200000) return 3
    if (value < 0x10000000) return 4

    let size = 4
    for (
      let rest = Math.floor(value / 0x10000000);
      rest > 0;
      rest = Math.floor(rest / 0x80)
    ) {
      size += 1
    }
    return size
  }

  /**
   * Writes an integer from minus 2 to the 52 up to just under 2 to the 52, zigzagged so small negatives stay small
   * @param value an integer in that range
   */
  public writeVarInt(value: number): this {
    if (!Number.isInteger(value) || value < -(2 ** 52) || value >= 2 ** 52) {
      throw new RangeError('Value is out of range')
    }

    return this.writeVarUint(value >= 0 ? value * 2 : -value * 2 - 1)
  }

  /**
   * Reads an integer written by writeVarInt
   */
  public readVarInt(): number {
    const zigzag = this.readVarUint()

    return zigzag % 2 === 0 ? zigzag / 2 : -(zigzag + 1) / 2
  }

  /**
   * Decodes that many bytes as UTF-8
   * @param size length in bytes, not characters
   */
  public readString(size: number): string {
    if (this.storage === ByteBuf.released) throw new Error('Frame was released')

    const start = this.base + this.advanceReader(size)
    return ByteBuf.utf8Slice.call(this.storage, start, start + size)
  }

  /**
   * Appends one byte, growing if needed
   * @param value low 8 bits are kept
   */
  public writeInt8(value: number): this {
    const start = this.advanceWriter(1)

    this.storage[this.base + start] = value & 0xff
    return this
  }

  /**
   * Appends one unsigned byte
   * @param value 0 to 255, anything else is masked
   */
  public writeUint8(value: number): this {
    const start = this.advanceWriter(1)

    this.storage[this.base + start] = value & 0xff
    return this
  }

  /**
   * Appends two bytes
   * @param value signed short
   * @param endian big by default
   */
  public writeInt16(value: number, endian: Endian = 'big'): this {
    const start = this.advanceWriter(2)

    this.storeUint16(this.base + start, value, endian)
    return this
  }

  /**
   * Appends two bytes
   * @param value unsigned short
   * @param endian big or little
   */
  public writeUint16(value: number, endian: Endian = 'big'): this {
    const start = this.advanceWriter(2)

    this.storeUint16(this.base + start, value, endian)
    return this
  }

  /**
   * Appends three bytes
   * @param value up to 16777215
   * @param endian big by default
   */
  public writeUint24(value: number, endian: Endian = 'big'): this {
    const start = this.advanceWriter(3)

    this.storeUint24(this.base + start, value, endian)
    return this
  }

  /**
   * Appends four bytes
   * @param value signed int
   * @param endian big or little
   */
  public writeInt32(value: number, endian: Endian = 'big'): this {
    const start = this.advanceWriter(4)

    this.storeUint32(this.base + start, value, endian)
    return this
  }

  /**
   * Appends four bytes
   * @param value unsigned int
   * @param endian big by default
   */
  public writeUint32(value: number, endian: Endian = 'big'): this {
    const start = this.advanceWriter(4)

    this.storeUint32(this.base + start, value, endian)
    return this
  }

  /**
   * Appends eight bytes
   * @param value signed bigint
   * @param endian big or little
   */
  public writeInt64(value: bigint, endian: Endian = 'big'): this {
    const start = this.advanceWriter(8)

    this.data.setBigInt64(this.base + start, value, endian === 'little')
    return this
  }

  /**
   * Appends eight bytes
   * @param value unsigned bigint
   * @param endian big by default
   */
  public writeUint64(value: bigint, endian: Endian = 'big'): this {
    const start = this.advanceWriter(8)

    this.data.setBigUint64(this.base + start, value, endian === 'little')
    return this
  }

  /**
   * Appends a single
   * @param value number to store
   * @param endian big or little
   */
  public writeFloat32(value: number, endian: Endian = 'big'): this {
    const start = this.advanceWriter(4)

    this.data.setFloat32(this.base + start, value, endian === 'little')
    return this
  }

  /**
   * Appends a double
   * @param value number to store
   * @param endian big by default
   */
  public writeFloat64(value: number, endian: Endian = 'big'): this {
    const start = this.advanceWriter(8)

    this.data.setFloat64(this.base + start, value, endian === 'little')
    return this
  }

  /**
   * Appends raw bytes, and a ByteBuf source has its reader moved to the end
   * @param source array to copy or buffer to drain
   */
  public writeBytes(source: Uint8Array | ByteBuf): this

  /**
   * Appends part of another buffer without touching its indexes, like Netty's writeBytes(src, index, length)
   * @param source buffer to copy from
   * @param index where in source to start
   * @param length how many bytes
   */
  public writeBytes(source: ByteBuf, index: number, length: number): this

  /**
   * Appends bytes from an array or another buffer
   * @param source array or buffer to copy from
   * @param index where in source to start, or undefined to drain its readable bytes
   * @param length how many bytes from index
   */
  public writeBytes(
    source: Uint8Array | ByteBuf,
    index?: number,
    length?: number,
  ): this {
    if (source instanceof ByteBuf) {
      if (index !== undefined) {
        const size = length ?? 0
        const from = source.checkIndex(index, size)
        const to = this.advanceWriter(size)
        ByteBuf.copyBytes(
          source.storage,
          from,
          this.storage,
          this.base + to,
          size,
        )
        return this
      }

      const size = source.readableBytes
      const from = source.base + source.advanceReader(size)
      const to = this.advanceWriter(size)
      ByteBuf.copyBytes(
        source.storage,
        from,
        this.storage,
        this.base + to,
        size,
      )
      return this
    }

    const start = this.advanceWriter(source.length)
    this.storage.set(source, this.base + start)
    return this
  }

  /**
   * Largest read that's quicker to allocate and copy than to slice
   */
  private static readonly smallCopy: number = 192

  /**
   * Copies bytes between arrays, natively unless the run is tiny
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

      ByteBuf.copyRange.call(source, target, to, from, from + size)
      return
    }

    let read = from
    let write = to
    const end = from + size
    while (read < end) target[write++] = source[read++] ?? 0
  }

  /**
   * UTF-8 encodes a string directly into a byte array and returns bytes written
   * @param value text to encode
   * @param target array receiving the bytes
   * @param offset where to start writing
   * @param length UTF-8 byte length of value
   */
  public static writeUtf8(
    value: string,
    target: Uint8Array,
    offset: number,
    length: number,
  ): number {
    if (length === 0) return 0

    if (length === value.length && length <= 128) {
      for (let index = 0; index < length; index++) {
        target[offset + index] = value.charCodeAt(index)
      }

      return length
    }

    return ByteBuf.utf8Write.call(target, value, offset, length)
  }

  /**
   * UTF-8 encodes and appends, hands back the byte count
   * @param value text to write
   */
  public writeString(value: string): number {
    const length = value.length
    if (length === 0) return 0

    if (length <= 1024) {
      const start = this.advanceWriter(length) + this.base
      const storage = this.storage
      let index = 0
      for (; index < length; index++) {
        const code = value.charCodeAt(index)
        if (code > 0x7f) break
        storage[start + index] = code
      }

      if (index === length) return length
      this.writerPosition -= length - index
      return index + this.writeEncoded(value.slice(index))
    }

    return this.writeEncoded(value)
  }

  /**
   * UTF-8 encodes and appends, for text that isn't plain ASCII
   * @param value text to write
   */
  private writeEncoded(value: string): number {
    const size = Buffer.byteLength(value, 'utf8')
    const start = this.advanceWriter(size) + this.base

    return ByteBuf.utf8Write.call(this.storage, value, start, size)
  }

  /**
   * Absolute index of the first match, -1 if there isn't one
   * @param value single byte or a sequence to look for
   * @param from where to start, readerIndex by default
   * @param to where to stop, writerIndex by default
   */
  public indexOf(
    value: number | Uint8Array,
    from: number = this.readerPosition,
    to: number = this.writerPosition,
  ): number {
    if (typeof value === 'number') return this.indexOfByte(value, from, to)

    const base = this.base
    const needle = value
    const end = base + Math.min(to, this.writerPosition) - needle.length + 1
    const first = needle[0]
    if (first === undefined) return Math.max(from, 0)

    let index = this.seek(first, base + Math.max(from, 0), end)
    while (index !== -1) {
      if (this.matches(index, needle)) return index - base

      index = this.seek(first, index + 1, end)
    }

    return -1
  }

  /**
   * Readable bytes as a view, not a copy, so don't hang on to it
   */
  public toUint8Array(): Uint8Array {
    const base = this.base
    if (
      base === 0 &&
      this.readerPosition === 0 &&
      this.writerPosition === this.storage.length
    ) {
      return this.storage
    }

    return this.storage.subarray(
      base + this.readerPosition,
      base + this.writerPosition,
    )
  }

  /**
   * Independent copy of just the readable part
   */
  public copy(): ByteBuf {
    return ByteBuf.wrap(
      this.storage.slice(
        this.base + this.readerPosition,
        this.base + this.writerPosition,
      ),
    )
  }

  /**
   * Same memory, own indexes, so two readers don't trip over each other
   */
  public duplicate(): ByteBuf {
    const duplicate = ByteBuf.create(
      this.storage,
      this.writerPosition,
      this.limit,
      this.base,
      this.end,
    )

    duplicate.readerPosition = this.readerPosition
    return duplicate
  }

  /**
   * Readable bytes as UTF-8, indexes untouched
   */
  public toString(): string {
    if (this.storage === ByteBuf.released) throw new Error('Frame was released')

    const base = this.base
    return ByteBuf.utf8Slice.call(
      this.storage,
      base + this.readerPosition,
      base + this.writerPosition,
    )
  }

  /**
   * Lazy DataView for the accessors that need one
   */
  private get data(): DataView {
    this.view ??= ByteBuf.viewOf(this.storage)
    return this.view
  }

  /**
   * Reads two raw bytes
   * @param start where they sit in storage
   * @param endian byte order
   */
  private loadUint16(start: number, endian: Endian): number {
    const first = this.storage[start] ?? 0
    const second = this.storage[start + 1] ?? 0

    return endian === 'big' ? (first << 8) | second : (second << 8) | first
  }

  /**
   * Reads three raw bytes
   * @param start where they sit in storage
   * @param endian byte order
   */
  private loadUint24(start: number, endian: Endian): number {
    const first = this.storage[start] ?? 0
    const middle = this.storage[start + 1] ?? 0
    const last = this.storage[start + 2] ?? 0

    return endian === 'big'
      ? (first << 16) | (middle << 8) | last
      : (last << 16) | (middle << 8) | first
  }

  /**
   * Reads four raw bytes as unsigned
   * @param start where they sit in storage
   * @param endian byte order
   */
  private loadUint32(start: number, endian: Endian): number {
    const bytes = this.storage
    const value =
      endian === 'big'
        ? ((bytes[start] ?? 0) << 24) |
          ((bytes[start + 1] ?? 0) << 16) |
          ((bytes[start + 2] ?? 0) << 8) |
          (bytes[start + 3] ?? 0)
        : ((bytes[start + 3] ?? 0) << 24) |
          ((bytes[start + 2] ?? 0) << 16) |
          ((bytes[start + 1] ?? 0) << 8) |
          (bytes[start] ?? 0)

    return value >>> 0
  }

  /**
   * Writes two raw bytes
   * @param start where they go in storage
   * @param value only the low 16 bits count
   * @param endian byte order
   */
  private storeUint16(start: number, value: number, endian: Endian): void {
    const high = (value >>> 8) & 0xff
    const low = value & 0xff

    this.storage[start] = endian === 'big' ? high : low
    this.storage[start + 1] = endian === 'big' ? low : high
  }

  /**
   * Writes three raw bytes
   * @param start where they go in storage
   * @param value only the low 24 bits count
   * @param endian byte order
   */
  private storeUint24(start: number, value: number, endian: Endian): void {
    const high = (value >>> 16) & 0xff
    const low = value & 0xff

    this.storage[start] = endian === 'big' ? high : low
    this.storage[start + 1] = (value >>> 8) & 0xff
    this.storage[start + 2] = endian === 'big' ? low : high
  }

  /**
   * Writes four raw bytes
   * @param start where they go in storage
   * @param value only the low 32 bits count
   * @param endian byte order
   */
  private storeUint32(start: number, value: number, endian: Endian): void {
    const bytes = this.storage
    const big = endian === 'big'

    bytes[start] = (big ? value >>> 24 : value) & 0xff
    bytes[start + 1] = (big ? value >>> 16 : value >>> 8) & 0xff
    bytes[start + 2] = (big ? value >>> 8 : value >>> 16) & 0xff
    bytes[start + 3] = (big ? value : value >>> 24) & 0xff
  }

  /**
   * Throws if the range runs outside the array, otherwise returns index
   * @param index absolute offset
   * @param size bytes about to be touched
   */
  private checkIndex(index: number, size: number): number {
    const capacity = this.end - this.base
    if (
      (index | 0) === index &&
      (size | 0) === size &&
      index >= 0 &&
      size >= 0 &&
      index + size <= capacity
    ) {
      return this.base + index
    }

    const reason = ByteBuf.refusal(index, size, 0, capacity)
    throw new RangeError(reason ?? 'Index is out of range')
  }

  /**
   * Returns the old position, throws if there aren't enough readable bytes
   * @param size how far to move
   */
  private advanceReader(size: number): number {
    const start = this.readerPosition

    if ((size | 0) !== size || size < 0 || start + size > this.writerPosition) {
      const reason = ByteBuf.refusal(start, size, 0, this.writerPosition)
      throw new RangeError(reason ?? 'Index is out of range')
    }

    this.readerPosition = start + size
    return start
  }

  /**
   * Grows if needed and returns where the write should start
   * @param size how far to move
   */
  private advanceWriter(size: number): number {
    const start = this.writerPosition

    if ((size | 0) !== size || size < 0) throw new RangeError('Size is invalid')
    if (start + size > this.end - this.base) this.ensureWritable(size)

    this.writerPosition = start + size
    return start
  }

  /**
   * Single-byte search using the native indexOf
   * @param value byte to look for
   * @param from first index to check
   * @param to stops before this
   */
  private indexOfByte(value: number, from: number, to: number): number {
    const base = this.base
    const end = base + Math.min(to, this.writerPosition)
    const index = this.seek(value, base + Math.max(from, 0), end)

    return index === -1 ? -1 : index - base
  }

  /**
   * First index of a byte, or -1
   * @param value byte to look for
   * @param start first place to check
   * @param end stops before this
   */
  private seek(value: number, start: number, end: number): number {
    const storage = this.storage
    const size = end - start
    if (storage.length - end <= Math.max(size, ByteBuf.indexWindow)) {
      const index = storage.indexOf(value, start)
      return index < end ? index : -1
    }

    if (size > ByteBuf.scanAt) {
      const index = storage.subarray(start, end).indexOf(value)
      return index === -1 ? -1 : start + index
    }

    for (let index = start; index < end; index++) {
      if (storage[index] === value) return index
    }

    return -1
  }

  /**
   * Byte zero is already known to match, so this checks the rest
   * @param index where the candidate starts
   * @param needle sequence to compare
   */
  private matches(index: number, needle: Uint8Array): boolean {
    for (let offset = 1; offset < needle.length; offset++) {
      if (this.storage[index + offset] !== needle[offset]) return false
    }

    return true
  }
}

export { BitReader, BitWriter } from './bits/index.ts'
export { ByteBufPool } from './pool/index.ts'
export { Quantizer } from './quantizer/index.ts'
export type { QuantizerOptions } from './quantizer/index.ts'
