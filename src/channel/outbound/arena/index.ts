/**
 * A slab that staged writes are copied into, shared by every channel or owned by one
 * @class
 */
export class StagingArena {
  /**
   * Shared slab new runs start in, or null
   */
  private static current: StagingArena | null = null

  /**
   * Emptied shared slabs kept for later
   */
  private static readonly spares: StagingArena[] = []

  /**
   * Most emptied slabs kept around
   */
  private static readonly spareLimit = 16

  /**
   * Backing memory for every run in this slab
   */
  public readonly bytes: Uint8Array

  /**
   * First free byte
   */
  public top: number

  /**
   * False for a slab one channel keeps to itself
   */
  private readonly shared: boolean

  /**
   * Runs and queued pieces still pointing in here
   */
  private live: number

  /**
   * Empty slab
   * @param size bytes it holds
   * @param shared whether other channels write into it too
   */
  private constructor(size: number, shared: boolean) {
    this.bytes = new Uint8Array(size)
    this.top = 0
    this.shared = shared
    this.live = 0
  }

  /**
   * Shared slab with room for a new run, held for the caller
   * @param size bytes the run needs first
   * @param capacity size of a fresh slab
   */
  public static claim(size: number, capacity: number): StagingArena {
    const current = StagingArena.current
    if (current !== null && current.top + size <= current.bytes.length) {
      current.live += 1
      return current
    }

    const next = StagingArena.spares.pop() ?? new StagingArena(capacity, true)
    StagingArena.current = next
    next.live += 1
    return next
  }

  /**
   * Slab for one channel alone
   * @param size bytes it holds
   */
  public static solo(size: number): StagingArena {
    return new StagingArena(size, false)
  }

  /**
   * Whether other channels write into it too
   */
  public get isShared(): boolean {
    return this.shared
  }

  /**
   * Whether a run of this many bytes fits past the top
   * @param size bytes wanted
   */
  public fits(size: number): boolean {
    return this.top + size <= this.bytes.length
  }

  /**
   * Counts one more run or piece pointing in here
   */
  public hold(): void {
    this.live += 1
  }

  /**
   * Lets go of one run or piece, rewinding the slab once nothing points in
   */
  public release(): void {
    this.live -= 1
    if (this.live > 0) return

    this.top = 0
    if (!this.shared || this === StagingArena.current) return
    if (StagingArena.spares.length < StagingArena.spareLimit) {
      StagingArena.spares.push(this)
    }
  }
}
