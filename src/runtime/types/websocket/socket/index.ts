/**
 * Server-side WebSocket connection
 */
export type RuntimeWebSocket<T = unknown> = {
  /**
   * State attached during upgrade
   */
  data: T

  /**
   * Peer IP address
   */
  readonly remoteAddress: string

  /**
   * Thread that holds it, if it isn't this one
   */
  readonly thread?: number

  /**
   * Connection ready state
   */
  readonly readyState: number

  /**
   * Sends a binary WebSocket message
   * @param bytes payload bytes
   */
  sendBinary(bytes: Uint8Array): number

  /**
   * Sends a UTF-8 text WebSocket message
   * @param text message text
   */
  sendText(text: string): number

  /**
   * Sends a ping control frame
   * @param bytes optional ping payload
   */
  ping(bytes?: Uint8Array): number

  /**
   * Sends a pong control frame
   * @param bytes optional pong payload
   */
  pong(bytes?: Uint8Array): number

  /**
   * Starts a graceful WebSocket close handshake
   * @param code RFC 6455 close status code
   * @param reason UTF-8 close reason
   */
  close(code?: number, reason?: string): void

  /**
   * Drops the underlying transport immediately
   */
  terminate(): void

  /**
   * Batches writes issued inside the callback
   * @param callback work whose writes should coalesce
   */
  cork(callback: () => void): void

  /**
   * Subscribes this socket to a pub-sub topic
   * @param topic topic name
   */
  subscribe(topic: string): void

  /**
   * Unsubscribes this socket from a pub-sub topic
   * @param topic topic name
   */
  unsubscribe(topic: string): void

  /**
   * Reports whether this socket is subscribed to a topic
   * @param topic topic name
   */
  isSubscribed(topic: string): boolean

  /**
   * Queued outbound bytes
   */
  getBufferedAmount(): number

  /**
   * Publishes a message to every other subscriber of a topic
   * @param topic topic name
   * @param message binary or text payload
   */
  publish(topic: string, message: Uint8Array | string): number

  /**
   * Pauses reading frames from the peer
   */
  pause(): void

  /**
   * Resumes reading frames from the peer
   */
  resume(): void
}
