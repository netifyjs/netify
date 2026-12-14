/**
 * Hears bytes another shard sent on one topic
 * @param bytes the payload
 * @param from the shard that sent them
 */
export type ShardBytesListener = (bytes: Uint8Array, from: number) => void
