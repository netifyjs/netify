/**
 * The parts of a native socket the outbound side uses
 */
export type WebSocketSink = {
  /**
   * 1 while open
   */
  readonly readyState: number

  /**
   * Whether it groups sends by itself
   */
  readonly isBatching?: boolean

  /**
   * Sends a binary message
   * @param bytes the message
   */
  sendBinary(bytes: Uint8Array): number

  /**
   * Sends part of an array as a binary message
   * @param bytes where the message is
   * @param start its first byte
   * @param size how long it is
   */
  sendRange?(bytes: Uint8Array, start: number, size: number): number

  /**
   * Sends a text message
   * @param text the message
   */
  sendText(text: string): number

  /**
   * Sends a text message using a precomputed UTF-8 byte length
   * @param text the message
   * @param byteLength exact UTF-8 byte length
   */
  sendTextSized?(text: string, byteLength: number): number

  /**
   * Sends a ping
   * @param bytes its payload
   */
  ping(bytes: Uint8Array): number

  /**
   * Sends a pong
   * @param bytes its payload
   */
  pong(bytes: Uint8Array): number

  /**
   * Sends a close frame
   * @param code status
   * @param reason text
   */
  close(code: number, reason: string): void

  /**
   * Batches the sends made inside the callback
   * @param callback does the sends
   */
  cork(callback: () => void): unknown

  /**
   * Joins a topic
   * @param topic the topic
   */
  subscribe(topic: string): void

  /**
   * Leaves a topic
   * @param topic the topic
   */
  unsubscribe(topic: string): void

  /**
   * Bytes Bun still holds
   */
  getBufferedAmount(): number
}
