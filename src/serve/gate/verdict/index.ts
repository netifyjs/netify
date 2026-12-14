import type { RuntimeHeadersInit } from '../../../runtime/types/index.ts'

/**
 * What the upgrade hook decided
 */
export type UpgradeVerdict =
  | {
      /**
       * Let the client in
       */
      readonly accept: true

      /**
       * Data kept with the channel
       */
      readonly data?: unknown

      /**
       * Extra headers on the 101
       */
      readonly headers?: RuntimeHeadersInit
    }
  | {
      /**
       * Turn the client away
       */
      readonly accept: false

      /**
       * HTTP status to answer with
       */
      readonly status?: number
    }
