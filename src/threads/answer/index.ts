/**
 * What a connection thread says outside its batches
 */
export type ThreadAnswer =
  | {
      /**
       * It's listening
       */
      readonly kind: 'listening'

      /**
       * Bound interface
       */
      readonly hostname: string

      /**
       * Bound port
       */
      readonly port: number
    }
  | {
      /**
       * It couldn't listen, or something broke later
       */
      readonly kind: 'refused' | 'fault'

      /**
       * What went wrong
       */
      readonly message: string

      /**
       * System error code, or null
       */
      readonly code: string | null
    }
