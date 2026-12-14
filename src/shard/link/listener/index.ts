/**
 * Called with a message from another shard
 */
export type ShardListener = (data: unknown, from: number) => void
