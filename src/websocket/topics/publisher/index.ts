/**
 * Whatever publishes natively, a server or a socket
 */
export type TopicPublisher = {
  /**
   * Bun's own publish
   * @param topic the topic
   * @param message what to send
   */
  publish(topic: string, message: Uint8Array | string): number
}
