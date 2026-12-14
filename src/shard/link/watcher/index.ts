/**
 * Hears about a connection to another shard going away
 * @param shard the one that dropped
 */
export type ShardWatcher = (shard: number) => void
