import type { RuntimeSocket } from '../handle/index.ts'

/**
 * Lifecycle callbacks for a runtime stream socket
 */
export type RuntimeSocketHandler<T = unknown> = {
  /**
   * Fires after a socket opens
   * @param socket newly opened socket
   */
  readonly open?: ((socket: RuntimeSocket<T>) => void) | undefined

  /**
   * Fires with each inbound chunk
   * @param socket receiving socket
   * @param bytes incoming payload
   */
  readonly data?:
    ((socket: RuntimeSocket<T>, bytes: Uint8Array) => void) | undefined

  /**
   * Fires after write pressure clears
   * @param socket writable socket
   */
  readonly drain?: ((socket: RuntimeSocket<T>) => void) | undefined

  /**
   * Fires on a socket error
   * @param socket affected socket
   * @param error failure raised by the transport
   */
  readonly error?:
    ((socket: RuntimeSocket<T>, error: Error) => void) | undefined

  /**
   * Fires if an outbound connection fails before opening
   * @param socket failed socket
   * @param error connection error
   */
  readonly connectError?:
    ((socket: RuntimeSocket<T>, error: Error) => void) | undefined

  /**
   * Fires after the socket stays idle past its timeout
   * @param socket timed out socket
   */
  readonly timeout?: ((socket: RuntimeSocket<T>) => void) | undefined

  /**
   * Fires after the socket closes
   * @param socket closed socket
   * @param error closing error, or undefined
   */
  readonly close?:
    ((socket: RuntimeSocket<T>, error?: Error) => void) | undefined

  /**
   * Fires after a TLS handshake finishes
   * @param socket handshaking socket
   * @param success true if the handshake succeeded
   * @param authorizationError certificate error, or null
   */
  readonly handshake?:
    | ((
        socket: RuntimeSocket<T>,
        success: boolean,
        authorizationError: Error | null,
      ) => void)
    | undefined
}
