import type { ThreadSetup } from '../../../threads/setup/index.ts'

/**
 * What a thread needs to serve UDP
 */
export type UdpThreadSetup = ThreadSetup & {
  /**
   * Local addresses that each get a socket
   */
  readonly addresses: readonly string[]

  /**
   * Bytes of datagrams the kernel holds per socket, or null
   */
  readonly receiveBufferSize: number | null

  /**
   * Same for the way out
   */
  readonly sendBufferSize: number | null

  /**
   * Whether broadcasts may be sent
   */
  readonly broadcast: boolean

  /**
   * Hops a packet survives, or null
   */
  readonly ttl: number | null
}
