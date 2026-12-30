/**
 * Byte queue in shared memory with one writer and one reader
 * @class
 */
export class ThreadRing {
  /**
   * Bytes in front of the queue, with each cursor on its own cache line
   */
  private static readonly headerBytes: number = 256

  /**
   * Cursor of everything written
   */
  private static readonly written: number = 0

  /**
   * Cursor of everything read
   */
  private static readonly taken: number = 16

  /**
   * Flag of a sleeping reader
   */
  private static readonly asleep: number = 32

  /**
   * Flag of a writer that ran out of room
   */
  private static readonly starved: number = 48

  /**
   * Both cursors and both flags
   */
  private readonly cursors: Int32Array

  /**
   * The queue
   */
  private readonly bytes: Uint8Array

  /**
   * @param memory from ThreadRing.memory
   */
  public constructor(memory: SharedArrayBuffer) {
    this.cursors = new Int32Array(memory, 0, ThreadRing.headerBytes / 4)
    this.bytes = new Uint8Array(memory, ThreadRing.headerBytes)
  }

  /**
   * Shared memory for a ring whose reader is still asleep
   * @param capacity bytes it holds, a power of two
   */
  public static memory(capacity: number): SharedArrayBuffer {
    const memory = new SharedArrayBuffer(ThreadRing.headerBytes + capacity)

    new ThreadRing(memory).rest(true)
    return memory
  }

  /**
   * Bytes waiting to be read
   */
  public get size(): number {
    const { cursors } = this
    return (
      (Atomics.load(cursors, ThreadRing.written) -
        Atomics.load(cursors, ThreadRing.taken)) |
      0
    )
  }

  /**
   * Copies in as much as fits and says how much that was
   * @param source where the bytes are
   * @param start first byte
   * @param end one past the last byte
   */
  public write(source: Uint8Array, start: number, end: number): number {
    const { bytes, cursors } = this
    const count = Math.min(end - start, bytes.length - this.size)
    if (count <= 0) return 0

    const written = Atomics.load(cursors, ThreadRing.written)
    const from = written & (bytes.length - 1)
    const first = Math.min(count, bytes.length - from)
    bytes.set(source.subarray(start, start + first), from)
    if (first < count) {
      bytes.set(source.subarray(start + first, start + count), 0)
    }

    Atomics.store(cursors, ThreadRing.written, (written + count) | 0)
    return count
  }

  /**
   * Copies out what's waiting and says how much that was
   * @param target where the bytes go
   * @param start where they begin there
   * @param limit most bytes to take
   */
  public read(target: Uint8Array, start: number, limit: number): number {
    const { bytes, cursors } = this
    const count = Math.min(this.size, limit)
    if (count === 0) return 0

    const taken = Atomics.load(cursors, ThreadRing.taken)
    const from = taken & (bytes.length - 1)
    const first = Math.min(count, bytes.length - from)
    target.set(bytes.subarray(from, from + first), start)
    if (first < count) {
      target.set(bytes.subarray(0, count - first), start + first)
    }

    Atomics.store(cursors, ThreadRing.taken, (taken + count) | 0)
    return count
  }

  /**
   * Marks the reader as asleep or awake
   * @param asleep which one
   */
  public rest(asleep: boolean): void {
    Atomics.store(this.cursors, ThreadRing.asleep, asleep ? 1 : 0)
  }

  /**
   * Whether the reader was asleep, waking it is up to the caller
   */
  public rouse(): boolean {
    return this.claim(ThreadRing.asleep)
  }

  /**
   * Notes that the writer has more than fits
   */
  public starve(): void {
    Atomics.store(this.cursors, ThreadRing.starved, 1)
  }

  /**
   * Whether the writer was out of room, telling it is up to the caller
   */
  public feed(): boolean {
    return this.claim(ThreadRing.starved)
  }

  /**
   * Clears a flag, true if it was set
   * @param flag which one
   */
  private claim(flag: number): boolean {
    const { cursors } = this
    return (
      Atomics.load(cursors, flag) === 1 &&
      Atomics.exchange(cursors, flag, 0) === 1
    )
  }
}
