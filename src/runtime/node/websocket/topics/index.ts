import { Buffer } from 'node:buffer'

import type { NodeWebSocketAdapter } from '../socket/index.ts'
import { NodeWebSocketWire } from '../wire/index.ts'

/**
 * Manages WebSocket topic subscriptions and pre-framed fan-out publishing
 * @class
 */
export class NodeWebSocketTopics<T> {
  /**
   * Topic name to subscribed WebSocket adapters
   */
  private readonly topics: Map<string, Set<NodeWebSocketAdapter<T>>>

  /**
   * Sets up an empty topic registry
   */
  public constructor() {
    this.topics = new Map<string, Set<NodeWebSocketAdapter<T>>>()
  }

  /**
   * Counts sockets currently subscribed to a topic
   * @param topic topic name
   */
  public subscriberCount(topic: string): number {
    return this.topics.get(topic)?.size ?? 0
  }

  /**
   * Adds a subscriber to a topic
   * @param topic topic name
   * @param socket subscriber
   */
  public add(topic: string, socket: NodeWebSocketAdapter<T>): void {
    let members = this.topics.get(topic)
    if (members === undefined) {
      members = new Set<NodeWebSocketAdapter<T>>()
      this.topics.set(topic, members)
    }

    members.add(socket)
  }

  /**
   * Removes a subscriber from a topic
   * @param topic topic name
   * @param socket subscriber
   */
  public remove(topic: string, socket: NodeWebSocketAdapter<T>): void {
    const members = this.topics.get(topic)
    if (members === undefined) return

    members.delete(socket)
    if (members.size === 0) this.topics.delete(topic)
  }

  /**
   * Publishes to topic subscribers
   * @param topic topic name
   * @param message binary or text payload
   * @param excluded socket to skip, or null
   */
  public publish(
    topic: string,
    message: Uint8Array | string,
    excluded: NodeWebSocketAdapter<T> | null,
  ): number {
    const members = this.topics.get(topic)
    if (members === undefined || members.size === 0) return 0
    if (members.size === 1 && excluded !== null && members.has(excluded)) {
      return 0
    }

    const payloadBytes =
      typeof message === 'string'
        ? Buffer.byteLength(message, 'utf8')
        : message.byteLength
    const framed = NodeWebSocketWire.shared.encode(message, payloadBytes)

    let delivered = 0
    let backpressured = false
    for (const member of members) {
      if (member === excluded) continue

      const result = member.sendPreframed(framed, payloadBytes)
      if (result < 0) {
        backpressured = true
      } else if (result > 0) {
        delivered += payloadBytes
      }
    }

    return backpressured ? -1 : delivered
  }
}
