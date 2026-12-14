import type { RingBinding } from '../binding/index.ts'
import type { SharedRingOptions } from '../options/index.ts'

/**
 * Shared memory header layout and validation for ring buffers
 * @class
 */
export class RingLayout {
  /**
   * Shared singleton instance
   */
  public static readonly shared: RingLayout = new RingLayout()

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
   * Reserved header bytes across three cache lines
   */
  public static readonly headerBytes: number = 192

  /**
   * Int32 slot on its own cache line holding the write offset
   */
  public static readonly writeSlot: number = 16

  /**
   * Int32 slot on its own cache line holding the read offset
   */
  public static readonly readSlot: number = 32

  /**
   * Record length marker telling the reader to wrap to offset zero
   */
  public static readonly wrapSentinel: number = 0xffffffff

  /**
   * Magic tag written into the header to identify a ring
   */
  private static readonly magic: number = 0x4e545247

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
   * Prevents external instantiation
   */
  private constructor() {
    return
  }

  /**
   * Allocates and initialises a fresh ring header and buffer
   * @param options data capacity settings
   */
  public create(options: SharedRingOptions): RingBinding {
    const reason = this.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    const capacity = this.nextPowerOfTwo(
      options.capacity ?? RingLayout.defaultCapacity,
    )
    const buffer = new SharedArrayBuffer(RingLayout.headerBytes + capacity)
    const header = new Int32Array(buffer, 0, RingLayout.headerInts)
    Atomics.store(header, RingLayout.magicSlot, RingLayout.magic)
    Atomics.store(header, RingLayout.capacitySlot, capacity)
    Atomics.store(header, RingLayout.writeSlot, 0)
    Atomics.store(header, RingLayout.readSlot, 0)

    return { buffer, capacity, header }
  }

  /**
   * Validates an existing shared buffer and returns its binding
   * @param buffer shared memory from create().buffer
   */
  public validate(buffer: SharedArrayBuffer): RingBinding {
    if (!(buffer instanceof SharedArrayBuffer)) {
      throw new TypeError('Buffer is not a SharedArrayBuffer')
    }

    if (buffer.byteLength < RingLayout.headerBytes + RingLayout.minCapacity) {
      throw new RangeError('Ring buffer is too small')
    }

    const header = new Int32Array(buffer, 0, RingLayout.headerInts)
    if (Atomics.load(header, RingLayout.magicSlot) !== RingLayout.magic) {
      throw new RangeError('Ring header is invalid')
    }

    const capacity = Atomics.load(header, RingLayout.capacitySlot)
    if (
      capacity < RingLayout.minCapacity ||
      capacity > RingLayout.maxCapacity ||
      (capacity & (capacity - 1)) !== 0 ||
      buffer.byteLength !== RingLayout.headerBytes + capacity
    ) {
      throw new RangeError('Ring capacity is invalid')
    }

    const writePos = Atomics.load(header, RingLayout.writeSlot)
    const readPos = Atomics.load(header, RingLayout.readSlot)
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

    return { buffer, capacity, header }
  }

  /**
   * Why the options are unusable, or null
   * @param options caller settings
   */
  private refusal(options: SharedRingOptions): string | null {
    const capacity = options.capacity ?? RingLayout.defaultCapacity
    if (
      !Number.isInteger(capacity) ||
      capacity < RingLayout.minCapacity ||
      capacity > RingLayout.maxCapacity
    ) {
      return 'Ring capacity is invalid'
    }

    return null
  }

  /**
   * Smallest power of two at least as large as value
   * @param value positive integer capacity
   */
  private nextPowerOfTwo(value: number): number {
    let capacity = RingLayout.minCapacity
    while (capacity < value) capacity <<= 1

    return capacity
  }
}
