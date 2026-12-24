/**
 * First thing a connection thread hears
 */
export type ThreadStart = {
  /**
   * What it will listen for
   */
  readonly transport: 'websocket' | 'tcp' | 'udp'

  /**
   * Shared memory it reads from
   */
  readonly incoming: SharedArrayBuffer

  /**
   * Shared memory it writes to
   */
  readonly outgoing: SharedArrayBuffer
}
