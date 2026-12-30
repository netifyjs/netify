/**
 * Request a connection thread passes on for a verdict
 */
export type WebSocketThreadUpgrade = {
  /**
   * URL the client asked for
   */
  readonly url: string

  /**
   * HTTP method it used
   */
  readonly method: string

  /**
   * Request headers in order
   */
  readonly headers: readonly (readonly [string, string])[]

  /**
   * Peer IP
   */
  readonly address: string
}
