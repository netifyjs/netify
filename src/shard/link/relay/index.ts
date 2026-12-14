/**
 * Hears bytes relayed from another shard
 * @param topic what they were relayed on
 * @param bytes the payload
 * @param from the shard that sent them
 */
export type ShardRelay = (
  topic: string,
  bytes: Uint8Array,
  from: number,
) => void
