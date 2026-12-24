import type { LinkDiscovery } from '../../cluster/index.ts'
import type { ShardConnection } from '../../connection/index.ts'
import type { PeerTransport } from '../../transport/index.ts'

/**
 * Shards in the cluster right now
 * @class
 */
export class ShardMembers {
  /**
   * Keeps the list of shards
   */
  private readonly cluster: LinkDiscovery

  /**
   * Holds the connections to them
   */
  private readonly transport: PeerTransport

  /**
   * This shard
   */
  private readonly self: number

  /**
   * @param self this shard
   * @param cluster keeps the list of shards
   * @param transport holds the connections to them
   */
  public constructor(
    self: number,
    cluster: LinkDiscovery,
    transport: PeerTransport,
  ) {
    this.self = self
    this.cluster = cluster
    this.transport = transport
  }

  /**
   * Every shard's id in order, this one included
   */
  public get ids(): readonly number[] {
    return this.cluster.members
  }

  /**
   * How many shards there are, this one included
   */
  public get count(): number {
    return this.cluster.count
  }

  /**
   * How this shard is connected to each of the others
   */
  public get connections(): readonly ShardConnection[] {
    return this.cluster.members
      .filter((shard: number): boolean => shard !== this.self)
      .map((shard: number): ShardConnection => this.transport.view(shard))
  }

  /**
   * Whether shards come and go through discovery
   */
  public get isDynamic(): boolean {
    return this.cluster.isDynamic
  }

  /**
   * Whether this shard lost its place in the cluster
   */
  public get isFenced(): boolean {
    return this.cluster.isFenced
  }

  /**
   * Milliseconds a shard that left may still serve, 0 without discovery
   */
  public get grace(): number {
    return this.cluster.grace
  }

  /**
   * Whether a shard is part of the cluster
   * @param shard the id
   */
  public has(shard: number): boolean {
    return this.cluster.has(shard)
  }

  /**
   * Link protocol agreed with a shard, or null
   * @param shard the id
   */
  public versionOf(shard: number): number | null {
    return this.transport.versionOf(shard)
  }
}
