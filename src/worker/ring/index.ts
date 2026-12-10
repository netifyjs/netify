import { ByteBuf } from '../../buffer/index.ts'

/**
 * Settings for a shared memory ring buffer
 */
export type SharedRingOptions = {
  /**
   * Data region size in bytes, rounded up to a power of two
   */
  readonly capacity?: number
}

/**
 * Lock-free single-producer single-consumer byte-frame ring over shared memory
 * @class
 */
export class SharedRingBuffer {
  /**
   * Data region size used by default
   */
  public static readonly defaultCapacity: number = 65536

  /**
   * Smallest data region size allowed
   */
  public static readonly minCapacity: number = 64

  /**
   * Largest power-of-two data region size allowed
   */
  public static readonly maxCapacity: number = 0x40000000

  /**
   * Magic tag written into the header to identify a ring
   */
  private static readonly magic: number = 0x4e545247

  /**
   * Reserved header bytes across three cache lines
   */
  private static readonly headerBytes: number = 192

  /**
   * Number of 32-bit integers in the header
   */
  private static readonly headerInts: number = 48

  /**
   * Int32 slot holding the magic value
   */
  private static readonly magicSlot: number = 0

  /**
   * Int32 slot holding the data capacity
   */
  private static readonly capacitySlot: number = 1

  /**
   * Int32 slot on its own cache line holding the write offset
   */
  private static readonly writeSlot: number = 16

  /**
   * Int32 slot on its own cache line holding the read offset
   */
  private static readonly readSlot: number = 32

  /**
   * Record length marker telling the reader to wrap to offset zero
   */
  private static readonly wrapSentinel: number = 0xffffffff

  /**
   * Backing shared memory passed across threads
   */
  public readonly buffer: SharedArrayBuffer

  /**
   * Data region size in bytes
   */
  public readonly capacity: number

  /**
   * Atomic header words
   */
  private readonly header: Int32Array

  /**
   * Byte view over the data region
   */
  private readonly data: Uint8Array

  /**
   * 32-bit word view for aligned frame headers
   */
  private readonly words: Uint32Array

  /**
   * Bitmask for wrapping offsets within the data region
   */
  private readonly mask: number

  /**
   * Producer write offset cached privately
   */
  private localWritePos: number

  /**
   * Consumer read offset cached privately
   */
  private localReadPos: number

  /**
   * Builds views over an already validated shared buffer
   * @param buffer backing shared memory
   * @param capacity data region size in bytes
   * @param header int32 view over the header region
   */
  private constructor(
    buffer: SharedArrayBuffer,
    capacity: number,
    header: Int32Array,
  ) {
    this.buffer = buffer
    this.capacity = capacity
    this.header = header
    this.data = new Uint8Array(buffer, SharedRingBuffer.headerBytes, capacity)
    this.words = new Uint32Array(
      buffer,
      SharedRingBuffer.headerBytes,
      capacity >>> 2,
    )
    this.mask = capacity - 1
    this.localWritePos = Atomics.load(header, SharedRingBuffer.writeSlot)
    this.localReadPos = Atomics.load(header, SharedRingBuffer.readSlot)
  }

  /**
   * Allocates and initialises a fresh ring buffer
   * @param options data capacity settings
   */
  public static create(options: SharedRingOptions = {}): SharedRingBuffer {
    const reason = SharedRingBuffer.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    const capacity = SharedRingBuffer.nextPowerOfTwo(
      options.capacity ?? SharedRingBuffer.defaultCapacity,
    )
    const buffer = new SharedArrayBuffer(
      SharedRingBuffer.headerBytes + capacity,
    )
    const header = new Int32Array(buffer, 0, SharedRingBuffer.headerInts)
    Atomics.store(header, SharedRingBuffer.magicSlot, SharedRingBuffer.magic)
    Atomics.store(header, SharedRingBuffer.capacitySlot, capacity)
    Atomics.store(header, SharedRingBuffer.writeSlot, 0)
    Atomics.store(header, SharedRingBuffer.readSlot, 0)

    return new SharedRingBuffer(buffer, capacity, header)
  }

  /**
   * Attaches to an existing ring buffer created on another thread
   * @param buffer shared memory from create().buffer
   */
  public static from(buffer: SharedArrayBuffer): SharedRingBuffer {
    if (!(buffer instanceof SharedArrayBuffer)) {
      throw new TypeError('Buffer is not a SharedArrayBuffer')
    }

    if (
      buffer.byteLength <
      SharedRingBuffer.headerBytes + SharedRingBuffer.minCapacity
    ) {
      throw new RangeError('Ring buffer is too small')
    }

    const header = new Int32Array(buffer, 0, SharedRingBuffer.headerInts)
    if (
      Atomics.load(header, SharedRingBuffer.magicSlot) !==
      SharedRingBuffer.magic
    ) {
      throw new RangeError('Ring header is invalid')
    }

    const capacity = Atomics.load(header, SharedRingBuffer.capacitySlot)
    if (
      capacity < SharedRingBuffer.minCapacity ||
      capacity > SharedRingBuffer.maxCapacity ||
      (capacity & (capacity - 1)) !== 0 ||
      buffer.byteLength !== SharedRingBuffer.headerBytes + capacity
    ) {
      throw new RangeError('Ring capacity is invalid')
    }

    const writePos = Atomics.load(header, SharedRingBuffer.writeSlot)
    const readPos = Atomics.load(header, SharedRingBuffer.readSlot)
    if (
      writePos < 0 ||
      writePos >= capacity ||
      (writePos & 3) !== 0 ||
      readPos < 0 ||
      readPos >= capacity ||
      (readPos & 3) !== 0
    ) {
      throw new RangeError('Ring positions are invalid')
    }

    return new SharedRingBuffer(buffer, capacity, header)
  }

  /**
   * Ring bytes occupied between read and write positions
   */
  public get readableBytes(): number {
    const writePos = Atomics.load(this.header, SharedRingBuffer.writeSlot)
    const readPos = Atomics.load(this.header, SharedRingBuffer.readSlot)

    return (writePos - readPos) & this.mask
  }

  /**
   * Ring bytes still free before hitting the full guard
   */
  public get writableBytes(): number {
    const writePos = Atomics.load(this.header, SharedRingBuffer.writeSlot)
    const readPos = Atomics.load(this.header, SharedRingBuffer.readSlot)
    const used = (writePos - readPos) & this.mask

    return this.capacity - 4 - used
  }

  /**
   * Writes one frame into the ring, returning false if it does not fit
   * @param bytes frame payload to write
   */
  public write(bytes: Uint8Array): boolean {
    const length = bytes.length
    if (length > this.capacity - 8) return false

    const aligned = (length + 3) & ~3
    const recordSize = 4 + aligned
    const writePos = this.localWritePos
    const readPos = Atomics.load(this.header, SharedRingBuffer.readSlot)
    this.checkOffset(readPos)

    if (writePos >= readPos) {
      const tailSpace = this.capacity - writePos
      if (recordSize < tailSpace || (recordSize === tailSpace && readPos > 0)) {
        this.writeRecord(writePos, bytes, length)
        const nextWrite = (writePos + recordSize) & this.mask
        this.localWritePos = nextWrite
        Atomics.store(this.header, SharedRingBuffer.writeSlot, nextWrite)
        return true
      }

      if (recordSize < readPos) {
        this.writeRecord(0, bytes, length)
        this.words[writePos >>> 2] = SharedRingBuffer.wrapSentinel
        this.localWritePos = recordSize
        Atomics.store(this.header, SharedRingBuffer.writeSlot, recordSize)
        return true
      }

      const used = writePos - readPos
      if (recordSize <= this.capacity - 4 - used) {
        this.writeWrappedRecord(writePos, bytes, length)
        const nextWrite = (writePos + recordSize) & this.mask
        this.localWritePos = nextWrite
        Atomics.store(this.header, SharedRingBuffer.writeSlot, nextWrite)
        return true
      }

      return false
    }

    if (recordSize < readPos - writePos) {
      this.writeRecord(writePos, bytes, length)
      const nextWrite = writePos + recordSize
      this.localWritePos = nextWrite
      Atomics.store(this.header, SharedRingBuffer.writeSlot, nextWrite)
      return true
    }

    return false
  }

  /**
   * Reads the next frame into a fresh array, or null
   */
  public read(): Uint8Array | null {
    let readPos = this.localReadPos
    const writePos = Atomics.load(this.header, SharedRingBuffer.writeSlot)
    this.checkOffset(writePos)
    if (readPos === writePos) return null

    let length = this.words[readPos >>> 2] ?? 0
    if (length === SharedRingBuffer.wrapSentinel) {
      if (readPos < writePos) throw new RangeError('Frame is corrupted')

      readPos = 0
      this.localReadPos = 0
      Atomics.store(this.header, SharedRingBuffer.readSlot, 0)
      if (readPos === writePos) return null

      length = this.words[0] ?? 0
      if (length === SharedRingBuffer.wrapSentinel) {
        throw new RangeError('Frame is corrupted')
      }
    }

    if (length > this.capacity - 8) throw new RangeError('Frame is corrupted')

    const aligned = (length + 3) & ~3
    const recordSize = 4 + aligned
    const available = (writePos - readPos) & this.mask
    if (recordSize > available) {
      throw new RangeError('Frame is corrupted')
    }

    const payloadStart = (readPos + 4) & this.mask
    const firstChunk = Math.min(length, this.capacity - payloadStart)
    let result: Uint8Array
    if (firstChunk === length) {
      result = this.data.slice(payloadStart, payloadStart + length)
    } else {
      result = new Uint8Array(length)
      if (firstChunk > 0) {
        ByteBuf.copyBytes(this.data, payloadStart, result, 0, firstChunk)
      }

      ByteBuf.copyBytes(this.data, 0, result, firstChunk, length - firstChunk)
    }

    const nextRead = (readPos + recordSize) & this.mask
    this.localReadPos = nextRead
    Atomics.store(this.header, SharedRingBuffer.readSlot, nextRead)
    return result
  }

  /**
   * Copies the next frame into target, returning its length, -1 if empty or -2 if target is too small
   * @param target destination array for the frame bytes
   */
  public readInto(target: Uint8Array): number {
    let readPos = this.localReadPos
    const writePos = Atomics.load(this.header, SharedRingBuffer.writeSlot)
    this.checkOffset(writePos)
    if (readPos === writePos) return -1

    let length = this.words[readPos >>> 2] ?? 0
    if (length === SharedRingBuffer.wrapSentinel) {
      if (readPos < writePos) throw new RangeError('Frame is corrupted')

      readPos = 0
      this.localReadPos = 0
      Atomics.store(this.header, SharedRingBuffer.readSlot, 0)
      if (readPos === writePos) return -1

      length = this.words[0] ?? 0
      if (length === SharedRingBuffer.wrapSentinel) {
        throw new RangeError('Frame is corrupted')
      }
    }

    if (length > this.capacity - 8) throw new RangeError('Frame is corrupted')

    const aligned = (length + 3) & ~3
    const recordSize = 4 + aligned
    const available = (writePos - readPos) & this.mask
    if (recordSize > available) {
      throw new RangeError('Frame is corrupted')
    }

    if (target.length < length) return -2

    if (length > 0) {
      const payloadStart = (readPos + 4) & this.mask
      const firstChunk = Math.min(length, this.capacity - payloadStart)
      if (firstChunk === length) {
        ByteBuf.copyBytes(this.data, payloadStart, target, 0, length)
      } else {
        if (firstChunk > 0) {
          ByteBuf.copyBytes(this.data, payloadStart, target, 0, firstChunk)
        }

        ByteBuf.copyBytes(this.data, 0, target, firstChunk, length - firstChunk)
      }
    }

    const nextRead = (readPos + recordSize) & this.mask
    this.localReadPos = nextRead
    Atomics.store(this.header, SharedRingBuffer.readSlot, nextRead)
    return length
  }

  /**
   * Wakes waiters sleeping on the write offset
   * @param count most waiters to wake
   */
  public notify(count = 1): number {
    return Atomics.notify(this.header, SharedRingBuffer.writeSlot, count)
  }

  /**
   * Blocks the calling thread while the ring is empty
   * @param timeout milliseconds to wait before returning
   */
  public wait(timeout?: number): 'ok' | 'not-equal' | 'timed-out' {
    const readPos = this.localReadPos

    return timeout === undefined
      ? Atomics.wait(this.header, SharedRingBuffer.writeSlot, readPos)
      : Atomics.wait(this.header, SharedRingBuffer.writeSlot, readPos, timeout)
  }

  /**
   * Throws if a peer-supplied header offset is misaligned or out of bounds
   * @param position offset loaded from shared memory
   */
  private checkOffset(position: number): void {
    if (position < 0 || position >= this.capacity || (position & 3) !== 0) {
      throw new RangeError('Ring header is corrupted')
    }
  }

  /**
   * Writes the length prefix and payload bytes at an aligned data offset
   * @param offset aligned byte offset inside the data region
   * @param bytes payload bytes to copy
   * @param length payload byte count
   */
  private writeRecord(offset: number, bytes: Uint8Array, length: number): void {
    this.words[offset >>> 2] = length
    if (length > 0) this.data.set(bytes, offset + 4)
  }

  /**
   * Writes a length prefix and payload split across the end of the ring
   * @param offset aligned byte offset inside the data region
   * @param bytes payload bytes to copy
   * @param length payload byte count
   */
  private writeWrappedRecord(
    offset: number,
    bytes: Uint8Array,
    length: number,
  ): void {
    this.words[offset >>> 2] = length
    if (length === 0) return

    const payloadStart = (offset + 4) & this.mask
    const firstChunk = Math.min(length, this.capacity - payloadStart)
    if (firstChunk === length) {
      ByteBuf.copyBytes(bytes, 0, this.data, payloadStart, length)
      return
    }

    if (firstChunk > 0) {
      ByteBuf.copyBytes(bytes, 0, this.data, payloadStart, firstChunk)
    }

    ByteBuf.copyBytes(bytes, firstChunk, this.data, 0, length - firstChunk)
  }

  /**
   * Why the options are unusable, or null
   * @param options caller settings
   */
  private static refusal(options: SharedRingOptions): string | null {
    const capacity = options.capacity ?? SharedRingBuffer.defaultCapacity
    if (
      !Number.isInteger(capacity) ||
      capacity < SharedRingBuffer.minCapacity ||
      capacity > SharedRingBuffer.maxCapacity
    ) {
      return 'Ring capacity is invalid'
    }

    return null
  }

  /**
   * Smallest power of two at least as large as value
   * @param value positive integer capacity
   */
  private static nextPowerOfTwo(value: number): number {
    let capacity = SharedRingBuffer.minCapacity
    while (capacity < value) capacity <<= 1

    return capacity
  }
}
