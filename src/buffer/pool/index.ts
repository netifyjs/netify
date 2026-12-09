import type { ByteBuf } from '../index.ts'

/**
 * Size-classed free list of buffer objects that release hands back
 * @class
 */
export class ByteBufPool {
  /**
   * Most free buffers kept by default
   */
  public static readonly defaultLimit: number = 1024

  /**
   * Free buffers grouped into six power-of-two size classes
   */
  private readonly buckets: ByteBuf[][]

  /**
   * Most free buffers kept across every bucket
   */
  private readonly limit: number

  /**
   * Buffers currently held across all buckets
   */
  private total: number

  /**
   * Bucket index last touched by give or take
   */
  private lastBucket: number

  /**
   * Starts empty
   * @param limit most free buffers kept
   */
  public constructor(limit: number = ByteBufPool.defaultLimit) {
    this.buckets = [[], [], [], [], [], []]
    this.limit = limit
    this.total = 0
    this.lastBucket = 0
  }

  /**
   * Whether released buffers are discarded rather than cached
   */
  public get isDiscard(): boolean {
    return this.limit === 0
  }

  /**
   * A free buffer from a matching size class, or null
   * @param minCapacity preferred capacity in bytes, or zero for any bucket
   */
  public take(minCapacity = 0): ByteBuf | null {
    if (this.total === 0) return null

    if (minCapacity <= 0) {
      const recent = this.buckets[this.lastBucket]?.pop()
      if (recent !== undefined) {
        this.total -= 1
        return recent
      }

      for (let index = 0; index < this.buckets.length; index++) {
        const found = this.buckets[index]?.pop()
        if (found !== undefined) {
          this.lastBucket = index
          this.total -= 1
          return found
        }
      }

      return null
    }

    const index = ByteBufPool.bucketOf(minCapacity)
    const exact = this.buckets[index]?.pop()
    if (exact !== undefined) {
      this.total -= 1
      return exact
    }

    if (index + 1 < this.buckets.length) {
      const larger = this.buckets[index + 1]?.pop()
      if (larger !== undefined) {
        this.total -= 1
        return larger
      }
    }

    return null
  }

  /**
   * Keeps a released buffer in its size bucket for later
   * @param buffer one whose count reached zero
   */
  public give(buffer: ByteBuf): void {
    if (this.total >= this.limit) return

    const index = ByteBufPool.bucketOf(buffer.capacity)
    this.buckets[index]?.push(buffer)
    this.lastBucket = index
    this.total += 1
  }

  /**
   * Bucket index for a buffer capacity in bytes
   * @param capacity byte capacity to classify
   */
  private static bucketOf(capacity: number): number {
    if (capacity <= 256) return 0
    if (capacity <= 1024) return 1
    if (capacity <= 4096) return 2
    if (capacity <= 16384) return 3
    if (capacity <= 65536) return 4

    return 5
  }
}
