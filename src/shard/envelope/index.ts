/**
 * What a shard message is for
 */
export type ShardKind = 'send' | 'request' | 'reply'

/**
 * One message between shards, relayed by the cluster parent
 */
export type ShardMessage = {
  /**
   * What it's for
   */
  readonly kind: ShardKind

  /**
   * Sending shard
   */
  readonly from: number

  /**
   * Target shard, or -1 for every other shard
   */
  readonly to: number

  /**
   * Listener or handler name
   */
  readonly topic: string

  /**
   * Request id, 0 for plain sends
   */
  readonly id: number

  /**
   * The payload
   */
  readonly data: unknown

  /**
   * Why a request failed, or null
   */
  readonly error: string | null
}
