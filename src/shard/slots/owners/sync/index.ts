import { NoHandlerError } from '../../../link/error/absent/index.ts'
import { ShardStoppedError } from '../../../link/error/stopped/index.ts'
import type { SlotSnapshot } from '../snapshot/index.ts'
import type { SlotState } from '../state/index.ts'

/**
 * Swaps tables with shards that may have missed something
 * @class
 */
export class SlotSync {
  /**
   * Milliseconds before another try at a shard
   */
  private static readonly retryDelay: number = 1000

  /**
   * Shared slot ownership ledger
   */
  private readonly state: SlotState

  /**
   * Runs after every swap
   */
  private readonly onSwap: () => void

  /**
   * Shards to swap with and the earliest clock time for it
   */
  private readonly owed: Map<number, number>

  /**
   * Shards being asked right now
   */
  private readonly asking: Set<number>

  /**
   * Shards not heard from since the slots opened
   */
  private readonly unread: Set<number>

  /**
   * @param state shared slot ownership ledger
   * @param onSwap runs after every swap
   */
  public constructor(state: SlotState, onSwap: () => void) {
    this.state = state
    this.onSwap = onSwap
    this.owed = new Map<number, number>()
    this.asking = new Set<number>()
    this.unread = new Set<number>(state.others())
    for (const shard of this.unread) this.owed.set(shard, 0)
  }

  /**
   * Whether every shard around at the start has been read
   */
  public get isCaughtUp(): boolean {
    return this.unread.size === 0
  }

  /**
   * Swaps with a shard as soon as possible
   * @param shard one that joined
   */
  public greet(shard: number): void {
    this.owed.set(shard, 0)
  }

  /**
   * Swaps with a shard a moment from now
   * @param shard one that missed a message
   */
  public owe(shard: number): void {
    if (!this.state.link.has(shard)) return
    if ((this.owed.get(shard) ?? 0) > performance.now()) return

    this.owed.set(shard, performance.now() + SlotSync.retryDelay)
  }

  /**
   * Forgets a shard that left
   * @param shard the shard
   */
  public dropShard(shard: number): void {
    this.owed.delete(shard)
    this.unread.delete(shard)
  }

  /**
   * Swaps with every shard whose turn it is
   * @param now the clock
   */
  public run(now: number): void {
    for (const [shard, at] of [...this.owed]) {
      if (at > now || this.asking.has(shard)) continue

      this.owed.delete(shard)
      void this.swap(shard)
    }
  }

  /**
   * Takes in another shard's table and gives this one back
   * @param theirs what it knows, or null from a shard that just started
   * @param from the shard
   */
  public answer(theirs: unknown, from: number): SlotSnapshot {
    if (theirs === null) this.state.revive(from)
    else this.state.merge(theirs as SlotSnapshot, from, false)

    return this.state.snapshot(this.isCaughtUp)
  }

  /**
   * Trades tables with one shard
   * @param shard the shard
   */
  private async swap(shard: number): Promise<void> {
    this.asking.add(shard)
    try {
      const theirs = await this.state.link.request<SlotSnapshot>(
        shard,
        this.state.topic('table'),
        this.state.snapshot(this.isCaughtUp),
      )
      if (this.state.stopped) return

      this.state.merge(theirs, shard, !this.isCaughtUp)
      if (theirs.ready === undefined) this.state.repeat(shard)
      this.unread.delete(shard)
    } catch (err) {
      this.settle(shard, err)
    } finally {
      this.asking.delete(shard)
    }

    this.onSwap()
  }

  /**
   * Tries a shard again later, unless it has nothing to tell yet
   * @param shard the shard
   * @param err why it didn't answer
   */
  private settle(shard: number, err: unknown): void {
    if (err instanceof NoHandlerError || err instanceof ShardStoppedError) {
      this.owed.delete(shard)
      this.unread.delete(shard)
      return
    }

    this.state.logger.debug({ err, shard }, 'Slot table is waiting')
    this.owe(shard)
  }
}
