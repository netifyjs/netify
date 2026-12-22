import { Buffer } from 'node:buffer'

import { NodeTopicBatch } from '../batch/index.ts'
import type { NodeWebSocketAdapter } from '../socket/index.ts'
import { NodeWebSocketWire } from '../wire/index.ts'

/**
 * Subscribers and cached flat fan-out snapshot for a single topic
 */
type TopicGroup<T> = {
  /**
   * Subscribed WebSocket adapters
   */
  readonly members: Set<NodeWebSocketAdapter<T>>

  /**
   * Flat snapshot invalidated on membership changes, or null
   */
  snapshot: NodeWebSocketAdapter<T>[] | null
}

/**
 * Manages WebSocket topic subscriptions and pre-framed fan-out publishing
 * @class
 */
export class NodeWebSocketTopics<T> {
  /**
   * Topic name to subscriber group
   */
  private readonly topics: Map<string, TopicGroup<T>>

  /**
   * Frames waiting to go to one topic
   */
  public readonly batch: NodeTopicBatch<T>

  /**
   * Sets up an empty topic registry
   */
  public constructor() {
    this.topics = new Map<string, TopicGroup<T>>()
    this.batch = new NodeTopicBatch<T>()
  }

  /**
   * Counts sockets currently subscribed to a topic
   * @param topic topic name
   */
  public subscriberCount(topic: string): number {
    return this.topics.get(topic)?.members.size ?? 0
  }

  /**
   * Adds a subscriber to a topic
   * @param topic topic name
   * @param socket subscriber
   */
  public add(topic: string, socket: NodeWebSocketAdapter<T>): void {
    let group = this.topics.get(topic)
    if (group === undefined) {
      group = {
        members: new Set<NodeWebSocketAdapter<T>>(),
        snapshot: null,
      }
      this.topics.set(topic, group)
    }

    const before = group.members.size
    group.members.add(socket)
    if (group.members.size !== before) group.snapshot = null
  }

  /**
   * Removes a subscriber from a topic
   * @param topic topic name
   * @param socket subscriber
   */
  public remove(topic: string, socket: NodeWebSocketAdapter<T>): void {
    const group = this.topics.get(topic)
    if (group?.members.delete(socket) !== true) return

    if (group.members.size === 0) {
      this.topics.delete(topic)
    } else {
      group.snapshot = null
    }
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
    const group = this.topics.get(topic)
    if (group === undefined) return 0

    const members = group.members
    const count = members.size
    if (count === 0) return 0
    if (count === 1 && excluded !== null && members.has(excluded)) return 0

    let list = group.snapshot
    if (list === null) {
      list = Array.from<NodeWebSocketAdapter<T>>(members)
      group.snapshot = list
    }

    const payloadBytes =
      typeof message === 'string'
        ? Buffer.byteLength(message, 'utf8')
        : message.byteLength

    const wire = NodeWebSocketWire.shared
    const frameSize = wire.frameSize(payloadBytes)
    const batch = this.batch
    const offset = batch.reserve(list, excluded, frameSize, payloadBytes)
    if (offset >= 0) {
      if (typeof message === 'string') {
        wire.writeTextInto(batch.slab, offset, message, payloadBytes)
      } else {
        wire.writeBinaryInto(batch.slab, offset, message)
      }

      return batch.reached * payloadBytes
    }

    batch.settle()
    batch.book()

    const framed = wire.encode(message, payloadBytes)
    let reached = 0
    let backpressured = false
    let roomy = true
    const total = list.length
    for (let index = 0; index < total; index++) {
      const member = list[index]
      if (member === undefined || member === excluded) continue

      const result = member.sendPreframed(framed, payloadBytes)
      if (result < 0) backpressured = true
      if (result > 0) reached += 1
      if (result <= 0 || !member.hasRoom) roomy = false
    }

    if (roomy && reached > 1) batch.open(list, excluded, reached)
    return backpressured ? -1 : reached * payloadBytes
  }
}
