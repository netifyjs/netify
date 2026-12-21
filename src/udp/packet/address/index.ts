/**
 * Either end of a UDP packet
 */
export type PacketAddress = {
  /**
   * Host name or IP
   */
  readonly hostname: string

  /**
   * UDP port number
   */
  readonly port: number
}
