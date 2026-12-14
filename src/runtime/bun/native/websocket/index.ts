/**
 * Structural shape of a native Bun ServerWebSocket
 */
export type NativeBunServerWebSocket<T> = {
  /**
   * Caller-owned state attached during upgrade
   */
  data: T

  /**
   * Peer IP address
   */
  readonly remoteAddress: string

  /**
   * WebSocket ready state
   */
  readonly readyState: number

  /**
   * Sends a binary frame
   * @param bytes payload bytes
   */
  sendBinary(bytes: Uint8Array): number

  /**
   * Sends a text frame
   * @param text payload text
   */
  sendText(text: string): number

  /**
   * Sends a ping frame
   * @param bytes optional ping payload
   */
  ping(bytes?: Uint8Array): number

  /**
   * Sends a pong frame
   * @param bytes optional pong payload
   */
  pong(bytes?: Uint8Array): number

  /**
   * Initiates a close handshake
   * @param code close status code
   * @param reason close reason
   */
  close(code?: number, reason?: string): void

  /**
   * Destroys the connection
   */
  terminate(): void

  /**
   * Batches writes within callback
   * @param callback batched write work
   */
  cork(callback: () => void): void

  /**
   * Subscribes to a topic
   * @param topic topic name
   */
  subscribe(topic: string): void

  /**
   * Unsubscribes from a topic
   * @param topic topic name
   */
  unsubscribe(topic: string): void

  /**
   * Reports whether subscribed to a topic
   * @param topic topic name
   */
  isSubscribed(topic: string): boolean

  /**
   * Queued outbound bytes
   */
  getBufferedAmount(): number

  /**
   * Publishes to other topic subscribers
   * @param topic topic name
   * @param message payload to publish
   */
  publish(topic: string, message: Uint8Array | string): number

  /**
   * Pauses incoming frames
   */
  pause(): void

  /**
   * Resumes incoming frames
   */
  resume(): void
}
