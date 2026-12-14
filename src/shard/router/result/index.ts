/**
 * Outcome from one shard in a scatter call
 */
export type ScatterResult<R> =
  | {
      /**
       * Shard that answered
       */
      readonly shard: number

      /**
       * Marks a successful reply
       */
      readonly ok: true

      /**
       * Value returned by the handler
       */
      readonly value: R
    }
  | {
      /**
       * Shard that failed
       */
      readonly shard: number

      /**
       * Marks a failed reply
       */
      readonly ok: false

      /**
       * Failure returned for this shard
       */
      readonly error: Error
    }
