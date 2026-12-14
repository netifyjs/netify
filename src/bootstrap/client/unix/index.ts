/**
 * Connect to a Unix domain socket
 */
export type UnixConnectOptions = {
  /**
   * Filesystem path of the server socket
   */
  readonly unix: string
}
