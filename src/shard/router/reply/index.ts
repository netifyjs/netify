/**
 * Wire envelope distinguishing handler values from slot migration redirects
 */
export type RouteReply<R> =
  | {
      /**
       * Marks a handled reply
       */
      readonly ok: true

      /**
       * Return value from the handler
       */
      readonly value: R
    }
  | {
      /**
       * Marks a redirect reply
       */
      readonly ok: false

      /**
       * Signals that ownership moved away from the contacted shard
       */
      readonly moved: true

      /**
       * Best known replacement owner, or null
       */
      readonly owner: number | null
    }
