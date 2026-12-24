import type { RuntimeTlsOptions } from '../../tls/options/index.ts'
import type { RuntimeSocketHandler } from '../handler/index.ts'
import type { RuntimeRawConnection } from '../raw/index.ts'

/**
 * Options for opening a TCP or Unix stream listener
 */
export type RuntimeListenOptions<T = unknown> =
  | {
      /**
       * Interface to bind
       */
      readonly hostname?: string | undefined

      /**
       * Port to bind, 0 for an ephemeral port
       */
      readonly port: number

      /**
       * Whether multiple listeners may share the port
       */
      readonly reusePort?: boolean | undefined

      /**
       * TLS settings for secure listeners
       */
      readonly tls?: RuntimeTlsOptions | undefined

      /**
       * Admits a raw connection before TLS handshaking
       */
      readonly onRawConnection?:
        | ((
            remoteAddress: string,
            raw: RuntimeRawConnection,
          ) => (() => void) | false)
        | undefined

      /**
       * Callbacks for every accepted socket
       */
      readonly socket: RuntimeSocketHandler<T>

      /**
       * Hears about listener faults after the bind
       */
      readonly onError?: ((error: Error) => void) | undefined
    }
  | {
      /**
       * Unix domain socket path
       */
      readonly unix: string

      /**
       * TLS settings for secure listeners
       */
      readonly tls?: RuntimeTlsOptions | undefined

      /**
       * Admits a raw connection before TLS handshaking
       */
      readonly onRawConnection?:
        | ((
            remoteAddress: string,
            raw: RuntimeRawConnection,
          ) => (() => void) | false)
        | undefined

      /**
       * Callbacks for every accepted socket
       */
      readonly socket: RuntimeSocketHandler<T>

      /**
       * Hears about listener faults after the bind
       */
      readonly onError?: ((error: Error) => void) | undefined
    }
