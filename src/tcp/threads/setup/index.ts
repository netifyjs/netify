import type { ThreadSetup } from '../../../threads/setup/index.ts'

/**
 * What a thread needs to serve TCP
 */
export type TcpThreadSetup = ThreadSetup & {
  /**
   * Unix socket to bind in place of a port, or null
   */
  readonly unix: string | null

  /**
   * Whether the main thread checks connections before TLS starts
   */
  readonly gated: boolean
}
