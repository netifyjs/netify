import type { ByteBuf } from '../bytes/index.ts'

/**
 * Free list of buffer objects that release hands back
 * @class
 */
export class ByteBufPool {
  /**
   * Most free buffers kept by default
   */
  public static readonly defaultLimit: number = 1024

  /**
   * Free buffers waiting to be reused
   */
  private readonly free: ByteBuf[]

  /**
   * Most free buffers kept at once
   */
  private readonly limit: number

  /**
   * Starts empty
   * @param limit most free buffers kept
   */
  public constructor(limit: number = ByteBufPool.defaultLimit) {
    this.free = []
    this.limit = limit
  }

  /**
   * Whether released buffers are discarded rather than cached
   */
  public get isDiscard(): boolean {
    return this.limit === 0
  }

  /**
   * A free buffer from the pool, or null
   * @param minCapacity minimum byte capacity hint
   */
  public take(minCapacity = 0): ByteBuf | null {
    if (minCapacity < 0) return null

    return this.free.pop() ?? null
  }

  /**
   * Keeps a released buffer for later
   * @param buffer one whose count reached zero
   */
  public give(buffer: ByteBuf): void {
    if (this.free.length >= this.limit) return

    this.free.push(buffer)
  }
}
