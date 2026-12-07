import type {
  Discovery,
  ShardMember,
  ShardPeer,
  ShardSelf,
} from '../../member/index.ts'

/**
 * A raw entry from a list of shards
 */
export type ListedShard = {
  /**
   * Its id
   */
  readonly id: unknown

  /**
   * Where it listens
   */
  readonly address: unknown
}

/**
 * Discovery from a list someone else keeps, like a file or DNS
 * @class
 */
export abstract class DiscoveryAdapter implements Discovery {
  /**
   * Milliseconds a shard keeps serving after it last saw itself listed
   */
  public readonly lease: number

  /**
   * Half a lease, the longest a dropped shard may still think it's listed
   */
  public readonly grace: number

  /**
   * This shard, or null before it joins
   */
  private id: number | null

  /**
   * Highest id allowed plus one
   */
  private limit: number

  /**
   * When the last read that listed this shard began, or null
   */
  private confirmed: number | null

  /**
   * @param lease milliseconds a shard keeps serving unconfirmed
   */
  protected constructor(lease: number) {
    if (!Number.isInteger(lease) || lease < 1) {
      throw new RangeError('Lease is invalid')
    }

    this.lease = lease
    this.grace = lease / 2
    this.id = null
    this.limit = 0
    this.confirmed = null
  }

  /**
   * Takes the id this shard was given
   * @param self id, address and process
   */
  public join(self: ShardSelf): Promise<number> {
    const id = self.id ?? this.fallback()
    if (id === null || !Number.isInteger(id) || id < 0 || id >= self.limit) {
      return Promise.reject(new RangeError('Shard is invalid'))
    }

    this.id = id
    this.limit = self.limit
    return Promise.resolve(id)
  }

  /**
   * Every shard on the list right now
   */
  public async members(): Promise<readonly ShardMember[]> {
    const started = performance.now()
    const listed = await this.list()
    const members = DiscoveryAdapter.checked(listed, this.limit)
    if (members.some((member: ShardMember): boolean => member.id === this.id)) {
      this.confirmed = started
    }

    return members
  }

  /**
   * Half a lease after this shard last saw itself, forever before that
   */
  public safeUntil(): number {
    if (this.confirmed === null) return Infinity

    return this.confirmed + this.lease / 2
  }

  /**
   * Nothing to give up, the list is kept elsewhere
   */
  public leave(): Promise<void> {
    return Promise.resolve()
  }

  /**
   * Id for a shard that didn't ask for one, or null
   */
  protected fallback(): number | null {
    return null
  }

  /**
   * Reads the list
   */
  protected abstract list(): Promise<readonly ListedShard[]>

  /**
   * Turns raw entries into members, throwing on anything odd
   * @param listed what the source gave
   * @param limit highest id plus one
   */
  private static checked(
    listed: readonly ListedShard[],
    limit: number,
  ): ShardMember[] {
    const seen = new Set<number>()
    const members: ShardMember[] = []
    for (const entry of listed) {
      const id = entry.id
      const address = DiscoveryAdapter.addressOf(entry.address)
      if (typeof id !== 'number' || !Number.isInteger(id)) {
        throw new Error('Shard list is invalid')
      }

      if (id < 0 || id >= limit || seen.has(id) || address === null) {
        throw new Error('Shard list is invalid')
      }

      seen.add(id)
      members.push({ id, address, instance: null })
    }

    return members
  }

  /**
   * A listed address, or null if it isn't one
   * @param value what the entry held
   */
  public static addressOf(value: unknown): ShardPeer | null {
    if (typeof value !== 'object' || value === null) return null

    if ('unix' in value && typeof value.unix === 'string') {
      return value.unix === '' ? null : { unix: value.unix }
    }

    if (!('hostname' in value && 'port' in value)) return null

    const { hostname, port } = value
    if (typeof hostname !== 'string' || hostname === '') return null
    if (typeof port !== 'number' || !Number.isInteger(port)) return null
    if (port < 1 || port > 65535) return null

    return { hostname, port }
  }
}
