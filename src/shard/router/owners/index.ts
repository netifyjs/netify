import type { ShardMap } from '../../map/index.ts'
import { ShardSlots } from '../../slots/owners/index.ts'
import type { ShardRouterOptions } from '../options/index.ts'
import { RouteWire } from '../wire/index.ts'

/**
 * Looks up which shard answers for a key
 * @class
 */
export class RouteOwners {
  /**
   * Most milliseconds a message waits for a slot on the move
   */
  private static readonly patience: number = 1000

  /**
   * This shard
   */
  private readonly self: number

  /**
   * Dynamic slot ownership table, or null
   */
  private readonly slots: ShardSlots | null

  /**
   * Static shard hash map, or null
   */
  private readonly shards: ShardMap | null

  /**
   * @param options validated router configuration
   */
  public constructor(options: ShardRouterOptions) {
    this.self = options.link.id
    this.slots = options.slots ?? null
    this.shards = options.shards ?? null
  }

  /**
   * Shard answering for a key right now, or null
   * @param key routing key
   */
  public ownerOf(key: string | number): number | null {
    if (this.slots !== null) return this.slots.ownerOf(key)
    if (this.shards !== null) return this.shards.shardOf(key)

    return null
  }

  /**
   * Whether this shard answers for a key right now
   * @param key routing key
   */
  public owns(key: string | number): boolean {
    return this.ownerOf(key) === this.self
  }

  /**
   * Whether a message for a key belongs elsewhere or has to wait
   * @param key routing key
   */
  public isAway(key: string | number): boolean {
    if (this.slots === null) return false

    return !this.slots.serves(ShardSlots.slotOf(key))
  }

  /**
   * Waits a moment for a key's slot if it's on the move
   * @param key routing key
   * @param remaining milliseconds the caller has left, or null
   */
  public async settled(
    key: string | number,
    remaining: number | null,
  ): Promise<void> {
    if (this.slots === null) return

    const isShort = remaining !== null && remaining < RouteOwners.patience
    const limit = isShort ? remaining : RouteOwners.patience
    const slot = ShardSlots.slotOf(key)
    if (await RouteWire.within(this.slots.whenSettled(slot), limit)) return

    if (isShort) throw new Error('Request timed out')
  }
}
