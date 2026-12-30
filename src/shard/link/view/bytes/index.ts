import { RuntimeBytesHelper } from '../../../../runtime/bytes/index.ts'
import type { ShardBytesListener } from '../../bytes/index.ts'
import type { LinkContext } from '../../context/index.ts'
import type { ShardRelay } from '../../relay/index.ts'
import type { PeerTransport } from '../../transport/index.ts'
import type { RelayWire } from '../../wire/index.ts'

/**
 * Raw bytes between shards, sent without a structured clone
 * @class
 */
export class ShardBytes {
  /**
   * What every part of the link shares
   */
  private readonly context: LinkContext

  /**
   * Packs and hands out byte records
   */
  private readonly wire: RelayWire

  /**
   * Holds the connections to other shards
   */
  private readonly transport: PeerTransport

  /**
   * Throws for a shard outside the link
   */
  private readonly check: (shard: number) => void

  /**
   * @param context what every part of the link shares
   * @param wire packs and hands out byte records
   * @param transport holds the connections to other shards
   * @param check throws for a shard outside the link
   */
  public constructor(
    context: LinkContext,
    wire: RelayWire,
    transport: PeerTransport,
    check: (shard: number) => void,
  ) {
    this.context = context
    this.wire = wire
    this.transport = transport
    this.check = check
  }

  /**
   * Whether something hears relayed records
   */
  public get relays(): boolean {
    return this.wire.relays
  }

  /**
   * Hears the raw bytes other shards send on one topic
   * @param topic the topic
   * @param listener gets each payload and the shard it came from
   */
  public on(topic: string, listener: ShardBytesListener): void {
    this.wire.onBytes(topic, listener)
  }

  /**
   * Stops hearing raw bytes on a topic
   * @param topic the topic
   */
  public off(topic: string): void {
    this.wire.offBytes(topic)
  }

  /**
   * Hears everything other shards relay here, replacing any listener before it
   * @param listener called once per record
   */
  public onRelay(listener: ShardRelay): void {
    this.wire.onRelay(listener)
  }

  /**
   * Stops hearing relayed records
   */
  public offRelay(): void {
    this.wire.offRelay()
  }

  /**
   * Sends raw bytes to one shard after everything sent before, false if they were dropped
   * @param shard the target
   * @param topic the topic
   * @param bytes the payload
   */
  public send(shard: number, topic: string, bytes: Uint8Array): boolean {
    this.check(shard)

    const head = this.wire.headFor(topic, bytes.length)
    const size = head.length + bytes.length
    if (size + 2 > this.context.maxMessageSize) {
      throw new RangeError('Message is too large')
    }

    if (shard === this.context.id) {
      const copy = RuntimeBytesHelper.copyOf(bytes)
      queueMicrotask((): void => {
        this.wire.dispatchLocalBytes(topic, copy)
      })
      return true
    }

    const peer = this.transport.connect(shard)
    if (peer === null || this.transport.isBacked(peer, size)) {
      this.context.tally.shed += 1
      return false
    }

    this.context.tally.sent += 1
    this.wire.append(peer, head, bytes, size)
    this.transport.mark(peer)
    return true
  }

  /**
   * Sends raw bytes to several shards, encoded once
   * @param shards who gets them
   * @param topic the topic
   * @param bytes the payload
   */
  public relay(
    shards: readonly number[],
    topic: string,
    bytes: Uint8Array,
  ): void {
    if (this.context.isClosed) throw new Error('Link is closed')

    const head = this.wire.headFor(topic, bytes.length)
    const size = head.length + bytes.length
    if (size + 2 > this.context.maxMessageSize) {
      throw new RangeError('Message is too large')
    }

    for (const shard of shards) {
      if (shard === this.context.id) continue
      const peer = this.transport.connect(shard)
      if (peer === null || this.transport.isBacked(peer, size)) {
        this.context.tally.shed += 1
        continue
      }

      this.context.tally.sent += 1
      this.wire.append(peer, head, bytes, size)
      this.transport.mark(peer)
    }
  }
}
