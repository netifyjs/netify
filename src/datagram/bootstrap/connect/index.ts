import type { DatagramBindOptions } from '../bind/index.ts'

/**
 * Bind options plus the single peer to lock the socket to
 */
export type DatagramConnectOptions = {
  /**
   * Peer host name or IP
   */
  readonly remoteHostname: string

  /**
   * Peer port
   */
  readonly remotePort: number
} & DatagramBindOptions
