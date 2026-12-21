import type { ByteBuf } from '../../../buffer/index.ts'
import type { Channel } from '../../../channel/index.ts'
import type { RuntimeTimeout } from '../../../runtime/types/index.ts'
import type { LinkCipher } from '../../cipher/index.ts'
import type { ShardMessage } from '../../envelope/index.ts'

/**
 * Something waiting for a connection before it becomes a frame
 */
export type LinkFrame =
  | {
      /**
       * Messages that go out together
       */
      readonly messages: readonly ShardMessage[]
    }
  | {
      /**
       * Relayed records with their kind in front
       */
      readonly relayed: Uint8Array
    }

/**
 * A connection to another shard, or one being made
 */
export type LinkPeer = {
  /**
   * The shard at the other end
   */
  readonly shard: number

  /**
   * The channel, or null
   */
  channel: Channel | null

  /**
   * The channel while it's still shaking hands, or null
   */
  dialling: Channel | null

  /**
   * Cancels an in-flight dial, or null
   */
  dialAbort: AbortController | null

  /**
   * Messages waiting to go out together
   */
  queue: ShardMessage[]

  /**
   * Relayed records waiting to go out together, or null
   */
  relayed: ByteBuf | null

  /**
   * Recently sent relay buffer waiting for pending bytes to clear, or null
   */
  spareRelayed: ByteBuf | null

  /**
   * Target capacity for the next relay buffer
   */
  relayCapacity: number

  /**
   * Messages and relayed records waiting for the connection, in order
   */
  parked: LinkFrame[]

  /**
   * Bytes across the parked records
   */
  parkedBytes: number

  /**
   * How many messages are parked
   */
  parkedMessages: number

  /**
   * Seals frames to this shard, or null
   */
  cipher: LinkCipher | null

  /**
   * Link protocol agreed with this shard, 0 before the handshake
   */
  version: number

  /**
   * Gives up on a slow dial, or null
   */
  timer: RuntimeTimeout | null
}
