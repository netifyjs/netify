/**
 * Local side of a UDP socket, both parts optional
 */
export type DatagramBindOptions = {
  /**
   * Interface to bind, or all of them
   */
  readonly hostname?: string

  /**
   * Leave out or use 0 to let the OS pick
   */
  readonly port?: number

  /**
   * Bytes of datagrams the kernel holds for the socket, the system's default if left out
   */
  readonly receiveBufferSize?: number

  /**
   * Bytes of datagrams the kernel holds on the way out, the system's default if left out
   */
  readonly sendBufferSize?: number

  /**
   * Holds the sockets on this many other threads, handlers stay on this one
   */
  readonly threads?: number

  /**
   * Reuses each received packet once channelRead returns, off by default
   */
  readonly pooled?: boolean
}
