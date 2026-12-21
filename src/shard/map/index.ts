import { Runtime } from '../../runtime/index.ts'

/**
 * How many shards and where they listen
 */
export type ShardMapOptions = {
  /**
   * Number of shards
   */
  readonly count: number

  /**
   * Port of shard 0, each next shard is one higher
   */
  readonly port?: number
}

/**
 * Decides which shard owns a zone, room or player
 * @class
 */
export class ShardMap {
  /**
   * Number of shards
   */
  public readonly count: number

  /**
   * Port of shard 0
   */
  private readonly port: number

  /**
   * Sets up the map
   * @param options count and first port
   */
  public constructor(options: ShardMapOptions) {
    const reason = ShardMap.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    this.count = options.count
    this.port = options.port ?? 0
  }

  /**
   * Checks the count and port
   * @param options what the caller passed in
   */
  private static refusal(options: ShardMapOptions): string | null {
    if (!Number.isInteger(options.count) || options.count < 1) {
      return 'Shard count is invalid'
    }

    const port = options.port ?? 0
    if (!Number.isInteger(port) || port < 0 || port + options.count > 65536) {
      return 'Port is invalid'
    }

    return null
  }

  /**
   * The shard that owns a key, the same on every process
   * @param key a zone id or name
   */
  public shardOf(key: string | number): number {
    if (typeof key === 'number' && Number.isSafeInteger(key)) {
      return ((key % this.count) + this.count) % this.count
    }

    return Runtime.current.xxHash32(String(key)) % this.count
  }

  /**
   * Port a shard listens on
   * @param shard the shard
   */
  public portOf(shard: number): number {
    if (!Number.isInteger(shard) || shard < 0 || shard >= this.count) {
      throw new RangeError('Shard is invalid')
    }

    return this.port + shard
  }

  /**
   * Port of the shard that owns a key
   * @param key a zone id or name
   */
  public portFor(key: string | number): number {
    return this.portOf(this.shardOf(key))
  }
}
