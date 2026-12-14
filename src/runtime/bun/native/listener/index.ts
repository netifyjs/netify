/**
 * Structural shape of a native Bun listener
 */
export type NativeBunListener = {
  /**
   * Bound interface
   */
  readonly hostname?: string

  /**
   * Bound port
   */
  readonly port?: number

  /**
   * Stops the listener
   * @param closeActiveConnections drop open sockets as well
   */
  stop(closeActiveConnections?: boolean): void
}
