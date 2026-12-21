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
