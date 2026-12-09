import type { ByteBuf } from '../index.ts'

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
   * Buffers ready to be handed out again
   */
  private readonly free: ByteBuf[]

  /**
   * Most free buffers kept, the rest are left to the garbage collector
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
   * A free buffer, or null
   */
  public take(): ByteBuf | null {
    return this.free.pop() ?? null
  }

  /**
   * Keeps a released buffer for later
   * @param buffer one whose count reached zero
   */
  public give(buffer: ByteBuf): void {
    if (this.free.length < this.limit) this.free.push(buffer)
  }
}
