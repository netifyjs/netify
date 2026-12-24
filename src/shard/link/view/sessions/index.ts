/**
 * Sessions players can come back to on each shard
 * @class
 */
export class ShardSessions {
  /**
   * Topic shards look each other's sessions up on
   */
  public static readonly topic: string = 'netify:session'

  /**
   * Tokens of the sessions on this shard
   */
  private readonly tokens: Set<string>

  /**
   * Asks another shard about a token
   */
  private readonly ask: (shard: number, token: string) => Promise<boolean>

  /**
   * @param ask asks another shard about a token
   */
  public constructor(ask: (shard: number, token: string) => Promise<boolean>) {
    this.tokens = new Set<string>()
    this.ask = ask
  }

  /**
   * How many sessions this shard has
   */
  public get size(): number {
    return this.tokens.size
  }

  /**
   * Lets other shards find a session
   * @param token what the player comes back with
   */
  public add(token: string): void {
    this.tokens.add(token)
  }

  /**
   * Forgets a session that ended
   * @param token what the player would come back with
   */
  public delete(token: string): boolean {
    return this.tokens.delete(token)
  }

  /**
   * Forgets every session
   */
  public clear(): void {
    this.tokens.clear()
  }

  /**
   * Whether this shard has a session
   * @param token what the player comes back with
   */
  public has(token: string): boolean {
    return this.tokens.has(token)
  }

  /**
   * Whether another shard still has a session
   * @param shard shard to ask
   * @param token what the player comes back with
   */
  public isOn(shard: number, token: string): Promise<boolean> {
    return this.ask(shard, token)
  }
}
