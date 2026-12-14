/**
 * Structural shape of a native Bun TCP or Unix socket
 */
export type NativeBunSocket<T> = {
  /**
   * User data slot on the Bun socket
   */
  data: T

  /**
   * Peer IP address
   */
  readonly remoteAddress: string

  /**
   * Peer port number
   */
  readonly remotePort: number

  /**
   * Writes bytes or a slice to the socket
   * @param data bytes to write
   * @param byteOffset starting byte index
   * @param byteLength byte count
   */
  write(data: Uint8Array, byteOffset?: number, byteLength?: number): number

  /**
   * Half-closes the socket
   */
  end(): void

  /**
   * Destroys the socket immediately
   */
  terminate(): void

  /**
   * Pauses reads
   */
  pause(): void

  /**
   * Resumes reads
   */
  resume(): void

  /**
   * Sets TCP_NODELAY
   * @param enabled true to disable coalescing
   */
  setNoDelay(enabled?: boolean): void

  /**
   * Sets TCP keep-alive
   * @param enabled true to enable probes
   */
  setKeepAlive(enabled?: boolean): void

  /**
   * Sets idle timeout in seconds
   * @param seconds inactivity limit
   */
  timeout(seconds: number): void
}
