/**
 * Connected stream socket exposed by a runtime adapter
 */
export type RuntimeSocket<T = unknown> = {
  /**
   * Caller-owned state carried on the socket
   */
  data: T

  /**
   * Peer IP address, or empty for Unix sockets
   */
  readonly remoteAddress: string

  /**
   * Peer port number, or 0 for Unix sockets
   */
  readonly remotePort: number

  /**
   * Thread that holds it, if it isn't this one
   */
  readonly thread?: number

  /**
   * Writes bytes or a slice to the socket, or -1 if closed
   * @param bytes payload to send
   * @param offset starting byte index
   * @param length byte count to write
   */
  write(bytes: Uint8Array, offset?: number, length?: number): number

  /**
   * Whether writes retain passed buffers asynchronously after returning
   */
  readonly asyncWrite?: boolean

  /**
   * Writes owned bytes directly without copying, or -1 if closed
   * @param bytes immutable payload to send
   */
  readonly writeOwned?: (bytes: Uint8Array) => number

  /**
   * Buffers subsequent writes into one syscall batch
   */
  cork?(): void

  /**
   * Flushes a buffered batch of writes
   */
  uncork?(): void

  /**
   * Half-closes the writable side of the socket
   */
  end(): void

  /**
   * Abruptly destroys the socket
   */
  terminate(): void

  /**
   * Pauses inbound data delivery
   */
  pause(): void

  /**
   * Resumes inbound data delivery
   */
  resume(): void

  /**
   * Toggles Nagle's algorithm on TCP sockets
   * @param enabled true to send writes immediately
   */
  setNoDelay(enabled: boolean): void

  /**
   * Toggles TCP keep-alive probes
   * @param enabled true to enable probes
   */
  setKeepAlive(enabled: boolean): void

  /**
   * Sets the socket inactivity timeout in seconds
   * @param seconds idle limit, 0 to disable
   */
  timeout(seconds: number): void
}
