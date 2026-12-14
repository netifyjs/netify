import { ByteBuf } from '../../../buffer/index.ts'
import type { RingBinding } from '../binding/index.ts'
import { RingLayout } from '../layout/index.ts'
import type { SharedRingOptions } from '../options/index.ts'

/**
 * Lock-free single-producer single-consumer byte-frame ring over shared memory
 * @class
 */
export class SharedRingBuffer {
  /**
   * Data region size used by default
   */
  public static readonly defaultCapacity: number = RingLayout.defaultCapacity

  /**
   * Smallest data region size allowed
   */
  public static readonly minCapacity: number = RingLayout.minCapacity

  /**
   * Largest power-of-two data region size allowed
   */
  public static readonly maxCapacity: number = RingLayout.maxCapacity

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
   * Last observed consumer read offset on the producer side, or -1
   */
  private cachedReadPos: number

  /**
   * Last observed producer write offset on the consumer side
   */
  private cachedWritePos: number

  /**
   * Builds views over an already validated shared buffer
   * @param binding validated buffer, capacity and header view
   */
  private constructor(binding: RingBinding) {
    this.buffer = binding.buffer
    this.capacity = binding.capacity
    this.header = binding.header
    this.data = new Uint8Array(
      binding.buffer,
      RingLayout.headerBytes,
      binding.capacity,
    )
    this.words = new Uint32Array(
      binding.buffer,
      RingLayout.headerBytes,
      binding.capacity >>> 2,
    )
    this.mask = binding.capacity - 1
    this.localWritePos = Atomics.load(binding.header, RingLayout.writeSlot)
    this.localReadPos = Atomics.load(binding.header, RingLayout.readSlot)
    this.cachedReadPos = -1
    this.cachedWritePos = this.localReadPos
  }

  /**
   * Allocates and initialises a fresh ring buffer
   * @param options data capacity settings
   */
  public static create(options: SharedRingOptions = {}): SharedRingBuffer {
    return new SharedRingBuffer(RingLayout.shared.create(options))
  }

  /**
   * Attaches to an existing ring buffer created on another thread
   * @param buffer shared memory from create().buffer
   */
  public static from(buffer: SharedArrayBuffer): SharedRingBuffer {
    return new SharedRingBuffer(RingLayout.shared.validate(buffer))
  }

  /**
   * Ring bytes occupied between read and write positions
   */
  public get readableBytes(): number {
    const writePos = Atomics.load(this.header, RingLayout.writeSlot)
    const readPos = Atomics.load(this.header, RingLayout.readSlot)

    return (writePos - readPos) & this.mask
  }

  /**
   * Ring bytes still free before hitting the full guard
   */
  public get writableBytes(): number {
    const writePos = Atomics.load(this.header, RingLayout.writeSlot)
    const readPos = Atomics.load(this.header, RingLayout.readSlot)
    const used = (writePos - readPos) & this.mask

    return this.capacity - 4 - used
  }

  /**
   * Writes one frame into the ring, false if it does not fit
   * @param bytes frame payload to write
   */
  public write(bytes: Uint8Array): boolean {
    const length = bytes.length
    if (length > this.capacity - 8) return false

    const aligned = (length + 3) & ~3
    const recordSize = 4 + aligned
    const writePos = this.localWritePos
    if (
      this.cachedReadPos >= 0 &&
      this.tryWrite(writePos, this.cachedReadPos, bytes, length, recordSize)
    ) {
      return true
    }

    const readPos = Atomics.load(this.header, RingLayout.readSlot)
    this.checkOffset(readPos)
    this.cachedReadPos = readPos
    return this.tryWrite(writePos, readPos, bytes, length, recordSize)
  }

  /**
   * Attempts to write one frame against a known consumer read offset
   * @param writePos current producer write offset
   * @param readPos known consumer read offset
   * @param bytes frame payload to write
   * @param length payload byte count
   * @param recordSize aligned record size including header
   */
  private tryWrite(
    writePos: number,
    readPos: number,
    bytes: Uint8Array,
    length: number,
    recordSize: number,
  ): boolean {
    if (writePos >= readPos) {
      const tailSpace = this.capacity - writePos
      if (recordSize < tailSpace || (recordSize === tailSpace && readPos > 0)) {
        this.writeRecord(writePos, bytes, length)
        const nextWrite = (writePos + recordSize) & this.mask
        this.localWritePos = nextWrite
        Atomics.store(this.header, RingLayout.writeSlot, nextWrite)
        return true
      }

      if (recordSize < readPos) {
        this.writeRecord(0, bytes, length)
        this.words[writePos >>> 2] = RingLayout.wrapSentinel
        this.localWritePos = recordSize
        Atomics.store(this.header, RingLayout.writeSlot, recordSize)
        return true
      }

      const used = writePos - readPos
      if (recordSize <= this.capacity - 4 - used) {
        this.writeWrappedRecord(writePos, bytes, length)
        const nextWrite = (writePos + recordSize) & this.mask
        this.localWritePos = nextWrite
        Atomics.store(this.header, RingLayout.writeSlot, nextWrite)
        return true
      }

      return false
    }

    if (recordSize < readPos - writePos) {
      this.writeRecord(writePos, bytes, length)
      const nextWrite = writePos + recordSize
      this.localWritePos = nextWrite
      Atomics.store(this.header, RingLayout.writeSlot, nextWrite)
      return true
    }

    return false
  }

  /**
   * Reads the next frame into a fresh array, or null
   */
  public read(): Uint8Array | null {
    let readPos = this.localReadPos
    let writePos = this.cachedWritePos
    if (readPos === writePos) {
      writePos = Atomics.load(this.header, RingLayout.writeSlot)
      this.checkOffset(writePos)
      this.cachedWritePos = writePos
      if (readPos === writePos) return null
    }

    let length = this.words[readPos >>> 2] ?? 0
    if (length === RingLayout.wrapSentinel) {
      if (readPos < writePos) throw new RangeError('Frame is corrupted')

      readPos = 0
      this.localReadPos = 0
      Atomics.store(this.header, RingLayout.readSlot, 0)
      if (readPos === writePos) return null

      length = this.words[0] ?? 0
      if (length === RingLayout.wrapSentinel) {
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
    Atomics.store(this.header, RingLayout.readSlot, nextRead)
    return result
  }

  /**
   * Copies the next frame into target, -1 if empty or -2 if target is too small
   * @param target destination array for the frame bytes
   */
  public readInto(target: Uint8Array): number {
    let readPos = this.localReadPos
    let writePos = this.cachedWritePos
    if (readPos === writePos) {
      writePos = Atomics.load(this.header, RingLayout.writeSlot)
      this.checkOffset(writePos)
      this.cachedWritePos = writePos
      if (readPos === writePos) return -1
    }

    let length = this.words[readPos >>> 2] ?? 0
    if (length === RingLayout.wrapSentinel) {
      if (readPos < writePos) throw new RangeError('Frame is corrupted')

      readPos = 0
      this.localReadPos = 0
      Atomics.store(this.header, RingLayout.readSlot, 0)
      if (readPos === writePos) return -1

      length = this.words[0] ?? 0
      if (length === RingLayout.wrapSentinel) {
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
    Atomics.store(this.header, RingLayout.readSlot, nextRead)
    return length
  }

  /**
   * Wakes waiters sleeping on the write offset
   * @param count most waiters to wake
   */
  public notify(count = 1): number {
    return Atomics.notify(this.header, RingLayout.writeSlot, count)
  }

  /**
   * Blocks the calling thread while the ring is empty
   * @param timeout milliseconds to wait before returning
   */
  public wait(timeout?: number): 'ok' | 'not-equal' | 'timed-out' {
    const readPos = this.localReadPos

    return timeout === undefined
      ? Atomics.wait(this.header, RingLayout.writeSlot, readPos)
      : Atomics.wait(this.header, RingLayout.writeSlot, readPos, timeout)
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
    if (length > 0) ByteBuf.copyBytes(bytes, 0, this.data, offset + 4, length)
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
}
