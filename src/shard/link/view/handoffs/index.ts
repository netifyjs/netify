import type { LinkHandoff } from '../../handoff/index.ts'

/**
 * Players on their way to another shard
 * @class
 */
export class ShardHandoffs {
  /**
   * Keeps players until they're claimed
   */
  private readonly handoff: LinkHandoff

  /**
   * Throws for a shard outside the link
   */
  private readonly check: (shard: number) => void

  /**
   * @param handoff keeps players until they're claimed
   * @param check throws for a shard outside the link
   */
  public constructor(handoff: LinkHandoff, check: (shard: number) => void) {
    this.handoff = handoff
    this.check = check
  }

  /**
   * Keeps a player's state for another shard to claim and returns their token
   * @param shard the new shard
   * @param state anything structured clone can copy
   */
  public start(shard: number, state: unknown): string {
    this.check(shard)
    return this.handoff.handoff(shard, state)
  }

  /**
   * Takes a handed off player from their old shard, or null
   * @param token from start
   */
  public claim<T>(token: string): Promise<T | null> {
    return this.handoff.claim<T>(token)
  }

  /**
   * Takes back a player who never arrived, or null
   * @param token from start
   */
  public recall<T>(token: string): Promise<T | null> {
    return this.handoff.recall<T>(token)
  }

  /**
   * Waits for every handoff to leave
   */
  public drain(): Promise<void> {
    return this.handoff.drain()
  }
}
