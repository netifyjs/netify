import type { RuntimeUdpSocket } from '../socket/index.ts'

/**
 * Callbacks for an open UDP socket
 */
export type RuntimeUdpHandler = {
  /**
   * Fires for each received datagram
   * @param socket receiving socket
   * @param bytes datagram payload
   * @param port sender port
   * @param address sender IP address
   */
  readonly data?:
    | ((
        socket: RuntimeUdpSocket,
        bytes: Uint8Array,
        port: number,
        address: string,
      ) => void)
    | undefined

  /**
   * Fires after outbound UDP queue pressure clears
   * @param socket writable socket
   */
  readonly drain?: ((socket: RuntimeUdpSocket) => void) | undefined

  /**
   * Fires on a UDP socket error
   * @param socket affected socket
   * @param error transport error
   */
  readonly error?:
    ((socket: RuntimeUdpSocket, error: Error) => void) | undefined
}
