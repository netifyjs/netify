import type { ProbedThread } from '../../../../inspection/thread/index.ts'
import type { RuntimeUdpRemoteAddress } from '../address/index.ts'
import type { RuntimeUdpBufferKind } from '../kind/index.ts'
import type { RuntimeUdpBufferResize } from '../resize/index.ts'

/**
 * Open UDP socket exposed by a runtime adapter
 */
export type RuntimeUdpSocket = {
  /**
   * Bound local address
   */
  readonly hostname: string

  /**
   * Bound local port
   */
  readonly port: number

  /**
   * Whether the socket has been closed
   */
  readonly closed: boolean

  /**
   * Datagrams it lost after taking them, if it keeps count
   */
  readonly lost?: number

  /**
   * Settles once a closed socket has let go of its port, or null if it has already
   */
  readonly released?: Promise<void> | null

  /**
   * Connected peer address, or null
   */
  readonly remoteAddress: RuntimeUdpRemoteAddress | null

  /**
   * Sends one datagram
   * @param bytes datagram payload
   * @param port recipient port for unconnected sockets
   * @param hostname recipient host for unconnected sockets
   */
  send(bytes: Uint8Array, port?: number, hostname?: string): boolean

  /**
   * Sends one owned immutable datagram without copying
   * @param bytes immutable datagram payload
   * @param port recipient port for unconnected sockets
   * @param hostname recipient host for unconnected sockets
   */
  sendOwned?(bytes: Uint8Array, port?: number, hostname?: string): boolean

  /**
   * Sends a batch of datagrams
   * @param packets payloads or target triples
   */
  sendMany(packets: readonly (Uint8Array | number | string)[]): number

  /**
   * Closes the UDP socket
   */
  close(): void

  /**
   * Toggles UDP broadcast delivery
   * @param enabled true to allow broadcast sends
   */
  setBroadcast(enabled: boolean): void

  /**
   * Sets the IP time-to-live hop limit
   * @param ttl hop count between 1 and 255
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

  /**
   * Resizes a kernel socket buffer, or null
   * @param kind receive or send buffer
   * @param size requested bytes
   */
  resizeBuffer(
    kind: RuntimeUdpBufferKind,
    size: number,
  ): RuntimeUdpBufferResize | null

  /**
   * How the threads that hold its connections are doing, if it has any
   */
  threads?(): readonly ProbedThread[]
}
