/**
 * Hears about a shard joining or leaving the cluster
 * @param shard the one that came or went
 */
export type ShardMembership = (shard: number) => void
