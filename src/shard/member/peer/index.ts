/**
 * Where a shard listens for other shards, over TCP or a Unix socket
 */
export type ShardPeer =
  | {
      /**
       * Host name or IP
       */
      readonly hostname: string

      /**
       * Port
       */
      readonly port: number
    }
  | {
      /**
       * Socket path
       */
      readonly unix: string
    }
