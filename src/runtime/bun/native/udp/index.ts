import type { RuntimeUdpRemoteAddress } from '../../../types/udp/address/index.ts'

/**
 * Structural shape of a native Bun UDP socket
 */
export type NativeBunUdpSocket = {
  /**
   * Bound local address
   */
  readonly hostname: string

  /**
   * Bound local port
   */
  readonly port: number

  /**
   * Whether the socket is closed
   */
  readonly closed: boolean

  /**
   * Connected peer address
   */
  readonly remoteAddress?: RuntimeUdpRemoteAddress

  /**
   * Underlying file descriptor
   */
  readonly fd?: number

  /**
   * Sends one datagram
   * @param data datagram payload
   * @param port recipient port
   * @param hostname recipient host
   */
  send(data: Uint8Array, port?: number, hostname?: string): boolean

  /**
   * Sends a batch of datagrams
   * @param packets payloads or triples
   */
  sendMany(packets: readonly (Uint8Array | number | string)[]): number

  /**
   * Closes the socket
   */
  close(): void

  /**
   * Toggles broadcast mode
   * @param enabled true to allow broadcast sends
   */
  setBroadcast(enabled: boolean): void

  /**
   * Sets IP TTL
   * @param ttl hop count
   */
  setTTL(ttl: number): void

  /**
   * Joins a multicast group
   * @param group multicast group address
   * @param interfaceAddress local interface address
   */
  addMembership(group: string, interfaceAddress?: string): boolean

  /**
   * Leaves a multicast group
   * @param group multicast group address
   * @param interfaceAddress local interface address
   */
  dropMembership(group: string, interfaceAddress?: string): boolean
}
