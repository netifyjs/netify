import { ByteBuf } from '../../../buffer/index.ts'
import type { Channel } from '../../../channel/index.ts'
import type { Logger } from '../../../logger/index.ts'
import { Runtime } from '../../../runtime/index.ts'
import type { LinkCipher } from '../../cipher/index.ts'
import type { ShardMessage } from '../../envelope/index.ts'
import { LinkBatch } from '../batch/index.ts'
import type { LinkPeer } from '../peer/index.ts'

/**
 * Serialises message batches and flushes framed bytes onto shard channels
 * @class
 */
export class LinkFramer {
  /**
   * Marks a frame of messages
   */
  public static readonly messageKind: number = 0

  /**
   * Marks a frame of relayed records
   */
  public static readonly relayKind: number = 1

  /**
   * Marks a frame of messages laid out flat
   */
  public static readonly flatKind: number = 2

  /**
   * First link protocol with flat messages
   */
  private static readonly flatSince: number = 6

  /**
   * Bytes of relayed records one frame is filled to
   */
  public static readonly relayLimit: number = 256 * 1024

  /**
   * Starting size of a relay buffer
   */
  public static readonly relayStart: number = 4096

  /**
   * Goes in front of a sealed frame, by its kind
   */
  private static readonly leads: readonly Uint8Array[] = [
    Uint8Array.of(0),
    Uint8Array.of(1),
    Uint8Array.of(2),
  ]

  /**
   * Most messages in one frame
   */
  private static readonly batchLimit: number = 1024

  /**
   * Frames up to this size are copied next to their length
   */
  private static readonly stagedBelow: number = 4092

  /**
   * Biggest message in bytes
   */
  private readonly maxMessageSize: number

  /**
   * Hears about serialisation failures
   */
  private readonly logger: Logger

  /**
   * Rejects a pending request whose envelope could not be framed
   */
  private readonly failRequest: (id: number, reason: string) => void

  /**
   * @param maxMessageSize biggest message in bytes
   * @param logger hears about serialisation errors
   * @param failRequest fails a pending request by id
   */
  public constructor(
    maxMessageSize: number,
    logger: Logger,
    failRequest: (id: number, reason: string) => void,
  ) {
    this.maxMessageSize = maxMessageSize
    this.logger = logger
    this.failRequest = failRequest
  }

  /**
   * Turns a connection's queued messages into frames, or parks them
   * @param peer the connection
   */
  public frameMessages(peer: LinkPeer): void {
    const queue = peer.queue
    if (queue.length === 0) return
    peer.queue = []

    if (peer.channel === null) {
      peer.parked.push({ messages: queue })
      peer.parkedMessages += queue.length
      return
    }

    this.frameBatches(peer, peer.channel, queue)
  }

  /**
   * Turns messages into frames on a channel
   * @param peer the connection
   * @param channel its channel
   * @param queue the messages
   */
  private frameBatches(
    peer: LinkPeer,
    channel: Channel,
    queue: readonly ShardMessage[],
  ): void {
    const isFlat = peer.version >= LinkFramer.flatSince
    const limit = LinkFramer.batchLimit
    for (let start = 0; start < queue.length; start += limit) {
      const batch =
        queue.length <= limit ? queue : queue.slice(start, start + limit)
      let bytes: Uint8Array
      try {
        bytes = Runtime.current.serialize(
          isFlat ? new LinkBatch(batch).flatten() : batch,
        )
      } catch {
        this.frameSingly(peer, channel, batch)
        continue
      }

      if (bytes.length > this.maxMessageSize) {
        this.frameSingly(peer, channel, batch)
        continue
      }

      const kind = isFlat ? LinkFramer.flatKind : LinkFramer.messageKind
      LinkFramer.write(channel, peer.cipher, kind, bytes)
    }
  }

  /**
   * Turns a connection's relayed records into a frame, or null
   * @param peer the connection
   */
  public frameRelay(peer: LinkPeer): ByteBuf | null {
    const relayed = peer.relayed
    if (relayed === null || relayed.readableBytes === 0) return null

    const used = relayed.readableBytes
    if (used > peer.relayCapacity) {
      peer.relayCapacity = Math.min(LinkFramer.relayLimit + 1, used)
    } else if (used * 4 < peer.relayCapacity) {
      peer.relayCapacity = Math.max(
        LinkFramer.relayStart,
        peer.relayCapacity >>> 1,
      )
    }

    const copied = LinkFramer.emitRelay(peer, relayed.toUint8Array())
    if (copied) {
      relayed.clear()
      return null
    }

    peer.relayed = null
    return peer.channel !== null &&
      relayed.capacity <= LinkFramer.relayLimit + 1
      ? relayed
      : null
  }

  /**
   * Sends everything waiting for a connection
   * @param peer the connection
   */
  public transmit(peer: LinkPeer): void {
    const channel = peer.channel
    if (channel === null) return

    const parked = peer.parked
    if (parked.length > 0) {
      peer.parked = []
      peer.parkedBytes = 0
      peer.parkedMessages = 0
      for (const frame of parked) {
        if ('messages' in frame)
          this.frameBatches(peer, channel, frame.messages)
        else LinkFramer.write(channel, peer.cipher, -1, frame.relayed)
      }
    }

    this.frameMessages(peer)
    const sent = this.frameRelay(peer)
    channel.flush()
    if (sent !== null && peer.relayed === null) {
      if (channel.pendingBytes === 0) {
        sent.clear()
        peer.relayed = sent
      } else {
        peer.spareRelayed = sent
      }
    }
  }

  /**
   * Gives each message of an oversized batch its own frame
   * @param peer the connection
   * @param channel its channel
   * @param batch messages too big to share one
   */
  private frameSingly(
    peer: LinkPeer,
    channel: Channel,
    batch: readonly ShardMessage[],
  ): void {
    for (const message of batch) {
      let single: Uint8Array
      try {
        single = Runtime.current.serialize([message])
      } catch (err) {
        this.logger.warn({ err }, 'Shard message could not be serialised')
        if (message.kind === 'request') {
          this.failRequest(message.id, 'Message could not be serialised')
        } else if (message.kind === 'reply') {
          this.emitReplyError(
            peer,
            channel,
            message,
            'Message could not be serialised',
          )
        }

        continue
      }

      if (single.length <= this.maxMessageSize) {
        LinkFramer.write(channel, peer.cipher, LinkFramer.messageKind, single)
      } else if (message.kind === 'request') {
        this.failRequest(message.id, 'Message is too large')
      } else if (message.kind === 'reply') {
        this.emitReplyError(peer, channel, message, 'Message is too large')
      }
    }
  }

  /**
   * Sends a compact error reply after a reply fails to frame
   * @param peer the connection
   * @param channel its channel
   * @param message reply that could not be framed
   * @param error reason reported to the requester
   */
  private emitReplyError(
    peer: LinkPeer,
    channel: Channel,
    message: ShardMessage,
    error: string,
  ): void {
    const compact: ShardMessage = {
      kind: 'reply',
      from: message.from,
      to: message.to,
      topic: message.topic,
      id: message.id,
      data: null,
      error,
    }
    let bytes: Uint8Array
    try {
      bytes = Runtime.current.serialize([compact])
    } catch {
      return
    }

    if (bytes.length <= this.maxMessageSize) {
      LinkFramer.write(channel, peer.cipher, LinkFramer.messageKind, bytes)
    }
  }

  /**
   * Writes relayed records or parks them, true if the body can be reused
   * @param peer the connection
   * @param body the records with their kind in front
   */
  private static emitRelay(peer: LinkPeer, body: Uint8Array): boolean {
    const channel = peer.channel
    if (channel !== null) {
      return LinkFramer.write(channel, peer.cipher, -1, body)
    }

    peer.parked.push({ relayed: body })
    peer.parkedBytes += body.length - 1
    return false
  }

  /**
   * Queues one frame on a channel, returning true if the caller may reuse body
   * @param channel where it goes
   * @param cipher seals the frame, or null
   * @param kind messages, relayed records or -1 if already in body
   * @param body what the frame carries
   */
  private static write(
    channel: Channel,
    cipher: LinkCipher | null,
    kind: number,
    body: Uint8Array,
  ): boolean {
    if (cipher !== null) {
      const lead = LinkFramer.leads[kind] ?? null
      cipher.sealTo(channel, body, lead)
      return true
    }

    if (kind < 0) {
      const size = body.length
      if (size <= LinkFramer.stagedBelow) {
        const offset = channel.reserve(size + 4)
        if (offset >= 0) {
          const target = channel.stagingBuffer
          target[offset] = size >>> 24
          target[offset + 1] = (size >>> 16) & 0xff
          target[offset + 2] = (size >>> 8) & 0xff
          target[offset + 3] = size & 0xff
          ByteBuf.copyBytes(body, 0, target, offset + 4, size)
          channel.commit()
          return true
        }
      }

      const headOffset = channel.reserve(4)
      if (headOffset >= 0) {
        const target = channel.stagingBuffer
        target[headOffset] = size >>> 24
        target[headOffset + 1] = (size >>> 16) & 0xff
        target[headOffset + 2] = (size >>> 8) & 0xff
        target[headOffset + 3] = size & 0xff
        channel.commit()
      } else {
        const head = new Uint8Array(4)
        head[0] = size >>> 24
        head[1] = (size >>> 16) & 0xff
        head[2] = (size >>> 8) & 0xff
        head[3] = size & 0xff
        channel.queueOutbound(head)
      }

      channel.send(body)
      return false
    }

    const size = body.length + 1
    if (size <= LinkFramer.stagedBelow) {
      const offset = channel.reserve(size + 4)
      if (offset >= 0) {
        const target = channel.stagingBuffer
        target[offset] = size >>> 24
        target[offset + 1] = (size >>> 16) & 0xff
        target[offset + 2] = (size >>> 8) & 0xff
        target[offset + 3] = size & 0xff
        target[offset + 4] = kind
        ByteBuf.copyBytes(body, 0, target, offset + 5, body.length)
        channel.commit()
        return true
      }
    }

    const headOffset = channel.reserve(5)
    if (headOffset >= 0) {
      const target = channel.stagingBuffer
      target[headOffset] = size >>> 24
      target[headOffset + 1] = (size >>> 16) & 0xff
      target[headOffset + 2] = (size >>> 8) & 0xff
      target[headOffset + 3] = size & 0xff
      target[headOffset + 4] = kind
      channel.commit()
    } else {
      const head = new Uint8Array(5)
      head[0] = size >>> 24
      head[1] = (size >>> 16) & 0xff
      head[2] = (size >>> 8) & 0xff
      head[3] = size & 0xff
      head[4] = kind
      channel.queueOutbound(head)
    }

    channel.send(body)
    return false
  }
}
