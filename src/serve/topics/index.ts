import type { OutgoingMessage, SendResult } from '../outbox/index.ts'

/**
 * Something a published message can be queued on
 */
export type TopicSubscriber = {
  /**
   * Queues behind whatever is already waiting
   * @param message what to send
   */
  sendNative(message: OutgoingMessage): SendResult
}

/**
 * Keeps published messages in order for sockets Bun is holding back
 * @class
 */
export class WebSocketTopics {
  /**
   * Backed up subscribers of each topic
   */
  private readonly slow: Map<string, Set<TopicSubscriber>>

  /**
   * Starts with nobody backed up
   */
  public constructor() {
    this.slow = new Map<string, Set<TopicSubscriber>>()
  }

  /**
   * Takes over a topic for a backed up subscriber
   * @param topic the topic
   * @param subscriber who backed up
   */
  public park(topic: string, subscriber: TopicSubscriber): void {
    const parked = this.slow.get(topic)
    if (parked !== undefined) {
      parked.add(subscriber)
      return
    }

    this.slow.set(topic, new Set<TopicSubscriber>([subscriber]))
  }

  /**
   * Hands a topic back to Bun for a subscriber
   * @param topic the topic
   * @param subscriber who caught up or left
   */
  public unpark(topic: string, subscriber: TopicSubscriber): void {
    const parked = this.slow.get(topic)
    if (parked === undefined) return

    parked.delete(subscriber)
    if (parked.size === 0) this.slow.delete(topic)
  }

  /**
   * Backed up subscribers on a topic
   * @param topic the topic
   */
  public count(topic: string): number {
    return this.slow.get(topic)?.size ?? 0
  }

  /**
   * Queues a published message on every backed up subscriber
   * @param topic the topic
   * @param content what was published
   * @param except the publisher, or null
   */
  public deliver(
    topic: string,
    content: Uint8Array | string,
    except: TopicSubscriber | null,
  ): void {
    if (this.slow.size === 0) return
    const parked = this.slow.get(topic)
    if (parked === undefined) return

    const message: OutgoingMessage =
      typeof content === 'string'
        ? { kind: 'text', text: content }
        : { kind: 'binary', bytes: content.slice() }
    for (const subscriber of parked) {
      if (subscriber !== except) subscriber.sendNative(message)
    }
  }
}
