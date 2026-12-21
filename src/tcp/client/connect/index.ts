/**
 * Connect over TCP
 */
export type TcpConnectOptions = {
  /**
   * Host name or IP of the server
   */
  readonly hostname: string

  /**
   * Server port
   */
  readonly port: number
}

/**
 * Connect to a Unix domain socket
 */
export type UnixConnectOptions = {
  /**
   * Filesystem path of the server socket
   */
  readonly unix: string
}

/**
 * Either a TCP or a Unix target
 */
export type ConnectOptions = TcpConnectOptions | UnixConnectOptions
