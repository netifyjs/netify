/**
 * One socket's side of topic delivery
 */
export type TopicSubscriber = {
  /**
   * Whether Bun is off its topics and they queue here
   */
  readonly isParked: boolean

  /**
   * Bytes Bun still holds for it
   */
  readonly bufferedAmount: number

  /**
   * Queues a published message behind whatever is waiting
   * @param message what was published
   * @param bytes exact byte length of the message
   */
  post(message: Uint8Array | string, bytes?: number): void

  /**
   * Moves its topics off Bun for now
   */
  park(): void
}
