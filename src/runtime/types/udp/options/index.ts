import type { RuntimeUdpHandler } from '../handler/index.ts'

/**
 * Options for opening a bound or connected UDP socket
 */
export type RuntimeUdpOptions = {
  /**
   * Local interface to bind
   */
  readonly hostname?: string | undefined

  /**
   * Local port to bind, 0 for any free port
   */
  readonly port?: number | undefined

  /**
   * Whether other sockets can bind the same port
   */
  readonly reusePort?: boolean | undefined

  /**
   * Optional peer to connect the socket to
   */
  readonly connect?:
    | {
        /**
         * Peer host or IP address
         */
        readonly hostname: string

        /**
         * Peer port number
         */
        readonly port: number
      }
    | undefined

  /**
   * Event callbacks for the socket
   */
  readonly socket: RuntimeUdpHandler

  /**
   * Requested kernel receive buffer size in bytes
   */
  readonly receiveBufferSize?: number | undefined

  /**
   * Requested kernel send buffer size in bytes
   */
  readonly sendBufferSize?: number | undefined
}
