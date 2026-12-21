/**
 * Settings for a circular queue
 */
export type RingQueueOptions = {
  /**
   * Starting slot count, rounded up to a power of two
   */
  readonly initialCapacity?: number
}

/**
 * Power-of-two circular queue with amortised constant push and shift
 * @class
 */
export class RingQueue<T> {
  /**
   * Starting slot count used by default
   */
  public static readonly defaultCapacity: number = 16

  /**
   * Largest power-of-two slot count allowed
   */
  private static readonly maxCapacity: number = 0x40000000

  /**
   * Backing slots laid out as a ring
   */
  private items: (T | undefined)[]

  /**
   * Slot index of the oldest item
   */
  private head: number

  /**
   * Items currently held in the ring
   */
  private count: number

  /**
   * Bitmask for wrapping indices around the ring
   */
  private mask: number

  /**
   * Sets up an empty ring
   * @param options initial capacity settings
   */
  public constructor(options: RingQueueOptions = {}) {
    const reason = RingQueue.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    const capacity = RingQueue.nextPowerOfTwo(
      options.initialCapacity ?? RingQueue.defaultCapacity,
    )
    this.items = new Array<T | undefined>(capacity)
    this.head = 0
    this.count = 0
    this.mask = capacity - 1
  }

  /**
   * Items currently waiting in the queue
   */
  public get length(): number {
    return this.count
  }

  /**
   * Whether the queue holds nothing
   */
  public get isEmpty(): boolean {
    return this.count === 0
  }

  /**
   * Puts an item back at the front, growing the ring if full
   * @param value item to store
   */
  public unshift(value: T): void {
    if (this.count === this.items.length) this.grow()

    this.head = (this.head - 1) & this.mask
    this.items[this.head] = value
    this.count += 1
  }

  /**
   * Appends an item at the back, growing the ring if full
   * @param value item to store
   */
  public push(value: T): void {
    if (this.count === this.items.length) this.grow()

    this.items[(this.head + this.count) & this.mask] = value
    this.count += 1
  }

  /**
   * Removes and returns the oldest item, or undefined
   */
  public shift(): T | undefined {
    if (this.count === 0) return undefined

    const head = this.head
    const value = this.items[head]
    this.items[head] = undefined
    this.head = (head + 1) & this.mask
    this.count -= 1
    if (this.count === 0) this.head = 0

    return value
  }

  /**
   * Oldest item without removing it, or undefined
   */
  public peek(): T | undefined {
    if (this.count === 0) return undefined

    return this.items[this.head]
  }

  /**
   * Item at a logical offset from the front, supporting negative offsets, or undefined
   * @param index offset from the oldest item
   */
  public at(index: number): T | undefined {
    if ((index | 0) !== index) return undefined

    const resolved = index < 0 ? this.count + index : index
    if (resolved < 0 || resolved >= this.count) return undefined

    return this.items[(this.head + resolved) & this.mask]
  }

  /**
   * Drops every item and clears its slot
   */
  public clear(): void {
    const items = this.items
    const mask = this.mask
    let slot = this.head

    for (let seen = 0; seen < this.count; seen++) {
      items[slot] = undefined
      slot = (slot + 1) & mask
    }

    this.head = 0
    this.count = 0
  }

  /**
   * Doubles the backing ring and lays items out from slot zero
   */
  private grow(): void {
    const previous = this.items
    const previousLength = previous.length
    const nextLength = previousLength * 2
    if (nextLength > RingQueue.maxCapacity) {
      throw new RangeError('Queue capacity is exceeded')
    }

    const next = new Array<T | undefined>(nextLength)
    const head = this.head
    const tail = previousLength - head

    for (let index = 0; index < tail; index++) {
      next[index] = previous[head + index]
    }

    for (let index = 0; index < head; index++) {
      next[tail + index] = previous[index]
    }

    this.items = next
    this.head = 0
    this.mask = nextLength - 1
  }

  /**
   * Why the options are unusable, or null
   * @param options caller settings
   */
  private static refusal(options: RingQueueOptions): string | null {
    const capacity = options.initialCapacity ?? RingQueue.defaultCapacity
    if (
      !Number.isInteger(capacity) ||
      capacity < 1 ||
      capacity > RingQueue.maxCapacity
    ) {
      return 'Initial capacity is invalid'
    }

    return null
  }

  /**
   * Smallest power of two at least as large as value
   * @param value positive integer capacity
   */
  private static nextPowerOfTwo(value: number): number {
    let capacity = 1
    while (capacity < value) capacity <<= 1

    return capacity
  }
}
