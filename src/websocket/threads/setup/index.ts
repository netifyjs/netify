import type { ThreadSetup } from '../../../threads/setup/index.ts'

/**
 * What a thread needs to serve WebSockets
 */
export type WebSocketThreadSetup = ThreadSetup & {
  /**
   * Biggest message a client may send
   */
  readonly maxPayloadLength: number

  /**
   * Seconds before an idle socket closes
   */
  readonly idleTimeout: number

  /**
   * Bytes the runtime may hold per socket
   */
  readonly backpressureLimit: number

  /**
   * Whether slow readers are dropped
   */
  readonly closeOnBackpressureLimit: boolean

  /**
   * Whether messages are compressed
   */
  readonly perMessageDeflate: boolean

  /**
   * Whether idle sockets are pinged
   */
  readonly sendPings: boolean

  /**
   * Whether pings and pongs are passed on
   */
  readonly controlFrames: boolean

  /**
   * Bytes held for a socket before its topics are parked
   */
  readonly parkLimit: number
}
