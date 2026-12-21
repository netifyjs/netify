import {
  type ShardLink,
  ShardSlots,
  type ShardSlotsOptions,
} from '../../../src/shard/index.ts'
import { MemoryLogger } from '../logger/index.ts'
import { KeyMover } from '../mover/index.ts'

/**
 * Slots called zones on one link, with what lives in them
 * @class
 */
export class Zones {
  /**
   * The slots
   */
  public readonly slots: ShardSlots

  /**
   * What lives in them
   */
  public readonly mover: KeyMover

  /**
   * Whatever they logged
   */
  public readonly logger: MemoryLogger

  /**
   * @param link carries the slots
   * @param options anything besides the link and name
   */
  public constructor(
    link: ShardLink,
    options: Partial<ShardSlotsOptions> = {},
  ) {
    this.mover = new KeyMover()
    this.logger = new MemoryLogger()
    this.slots = ShardSlots.of({
      link,
      name: 'zones',
      mover: this.mover,
      balance: false,
      settle: 100,
      logger: this.logger,
      ...options,
    })
  }

  /**
   * Full name of a slots topic
   * @param name the short name
   */
  public static topic(name: string): string {
    return `netify:slots:zones:${name}`
  }

  /**
   * How many slots are held across shards
   * @param all every shard
   */
  public static held(...all: readonly Zones[]): number {
    return all.reduce(
      (sum: number, zones: Zones): number => sum + zones.slots.stats.held,
      0,
    )
  }
}
