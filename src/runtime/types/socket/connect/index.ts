import type { RuntimeTlsOptions } from '../../tls/options/index.ts'
import type { RuntimeSocketHandler } from '../handler/index.ts'

/**
 * Options for dialling a TCP or Unix stream endpoint
 */
export type RuntimeConnectOptions<T = unknown> =
  | {
      /**
       * Target host or IP address
       */
      readonly hostname: string

      /**
       * Target port number
       */
      readonly port: number

      /**
       * TLS settings for secure connections
       */
      readonly tls?: RuntimeTlsOptions | undefined

      /**
       * Callbacks for the connected socket
       */
      readonly socket: RuntimeSocketHandler<T>

      /**
       * Gives up on the connection
       */
      readonly signal?: AbortSignal
    }
  | {
      /**
       * Target Unix domain socket path
       */
      readonly unix: string

      /**
       * TLS settings for secure connections
       */
      readonly tls?: RuntimeTlsOptions | undefined

      /**
       * Callbacks for the connected socket
       */
      readonly socket: RuntimeSocketHandler<T>

      /**
       * Gives up on the connection
       */
      readonly signal?: AbortSignal
    }
