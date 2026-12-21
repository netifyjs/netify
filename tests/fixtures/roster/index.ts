import {
  DiscoveryAdapter,
  type ListedShard,
  type ShardPeer,
} from '../../../src/shard/index.ts'

/**
 * A member list one shard sees, changed by hand
 * @class
 */
export class Roster extends DiscoveryAdapter {
  /**
   * Address of every shard there could be
   */
  private readonly peers: readonly ShardPeer[]

  /**
   * Ids listed right now
   */
  public listed: readonly number[]

  /**
   * @param peers address of every shard there could be
   * @param listed ids to start with
   * @param lease milliseconds a place lasts
   */
  public constructor(
    peers: readonly ShardPeer[],
    listed: readonly number[],
    lease = 10000,
  ) {
    super(lease)

    this.peers = peers
    this.listed = listed
  }

  /**
   * The list as it stands
   */
  protected list(): Promise<readonly ListedShard[]> {
    return Promise.resolve(
      this.listed.map((id: number): ListedShard => ({
        id,
        address: this.peers[id] ?? null,
      })),
    )
  }
}
