/**
 * Where a server listens
 */
export type ServerAddress =
  | {
      /**
       * Interface it's bound to
       */
      readonly hostname: string

      /**
       * Port it's bound to
       */
      readonly port: number
    }
  | {
      /**
       * Socket file it's bound to
       */
      readonly unix: string
    }
