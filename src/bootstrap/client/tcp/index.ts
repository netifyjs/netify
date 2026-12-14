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
