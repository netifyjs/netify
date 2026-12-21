/**
 * Listen on a Unix domain socket
 */
export type UnixBindOptions = {
  /**
   * Filesystem path to create the socket at
   */
  readonly unix: string
}
