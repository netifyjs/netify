/**
 * Answers a request from another shard
 */
export type ShardResponder = (data: unknown, from: number) => unknown
