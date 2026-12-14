import { ByteBuf } from '../../../buffer/index.ts'
import type { Logger } from '../../../logger/index.ts'
import { Runtime } from '../../../runtime/index.ts'
import type { ShardBytesListener } from '../bytes/index.ts'
import { LinkFramer } from '../framer/index.ts'
import type { LinkPeer } from '../peer/index.ts'
import type { ShardRelay } from '../relay/index.ts'
import type { LinkTally } from '../tally/index.ts'

/**
 * Cached UTF-8 topic bytes and decoded name
 */
type HeardTopic = {
  /**
   * Raw UTF-8 bytes of the topic
   */
  readonly bytes: Uint8Array

  /**
   * Decoded topic name
   */
  readonly name: string
}

/**
 * Who hears the bytes of one topic
 */
type BytesRoute = {
  /**
   * The topic as it's written in a record
   */
  readonly name: Uint8Array

  /**
   * Gets each payload
   */
  readonly listener: ShardBytesListener
}

/**
 * Encodes, batches and dispatches raw relayed byte records across shards
 * @class
 */
export class RelayWire {
  /**
   * Most record heads kept for raw bytes topics
   */
  private static readonly headLimit: number = 256

  /**
   * Turns topics into bytes
   */
  private static readonly encoder: TextEncoder = new TextEncoder()

  /**
   * This shard
   */
  private readonly id: number

  /**
   * Hears about listeners that threw
   */
  private readonly logger: Logger

  /**
   * Running totals
   */
  private readonly tally: LinkTally

  /**
   * Frame serialiser and flusher
   */
  private readonly framer: LinkFramer

  /**
   * Checks whether the link is closed
   */
  private readonly isClosed: () => boolean

  /**
   * Who hears raw bytes, by topic
   */
  private readonly routes: Map<string, BytesRoute>

  /**
   * Flat snapshot of raw bytes routes for indexed lookup
   */
  private routeList: BytesRoute[]

  /**
   * Record heads of the topics raw bytes were sent on
   */
  private readonly heads: Map<string, Uint8Array>

  /**
   * Hears relayed records, or null
   */
  private relayer: ShardRelay | null

  /**
   * Topic the relay head was built for
   */
  private relayTopic: string

  /**
   * Encoded topic with room for the payload size
   */
  private relayHead: Uint8Array

  /**
   * Bytes of the last topic that came in
   */
  private heardBytes: Uint8Array

  /**
   * The last topic that came in
   */
  private heardTopic: string

  /**
   * Bounded hash-to-string cache of recently received relay topics
   */
  private readonly heardCache: Map<number, HeardTopic>

  /**
   * @param id this shard
   * @param logger hears about failed listeners
   * @param tally shared counters
   * @param framer frame serialiser and flusher
   * @param isClosed checks whether the link closed
   */
  public constructor(
    id: number,
    logger: Logger,
    tally: LinkTally,
    framer: LinkFramer,
    isClosed: () => boolean,
  ) {
    this.id = id
    this.logger = logger
    this.tally = tally
    this.framer = framer
    this.isClosed = isClosed
    this.routes = new Map<string, BytesRoute>()
    this.routeList = []
    this.heads = new Map<string, Uint8Array>()
    this.relayer = null
    this.relayTopic = ''
    this.relayHead = new Uint8Array(0)
    this.heardBytes = new Uint8Array(0)
    this.heardTopic = ''
    this.heardCache = new Map<number, HeardTopic>()
  }

  /**
   * Hears everything other shards relay here, replacing any listener before it
   * @param listener called once per record
   */
  public onRelay(listener: ShardRelay): void {
    this.relayer = listener
  }

  /**
   * Stops hearing relayed records
   */
  public offRelay(): void {
    this.relayer = null
  }

  /**
   * Whether something hears relayed records
   */
  public get relays(): boolean {
    return this.relayer !== null
  }

  /**
   * Hears the raw bytes other shards send on one topic
   * @param topic the topic
   * @param listener gets each payload and the shard it came from
   */
  public onBytes(topic: string, listener: ShardBytesListener): void {
    this.routes.set(topic, {
      name: RelayWire.encoder.encode(topic),
      listener,
    })
    this.routeList = [...this.routes.values()]
  }

  /**
   * Stops hearing raw bytes on a topic
   * @param topic the topic
   */
  public offBytes(topic: string): void {
    if (this.routes.delete(topic)) {
      this.routeList = [...this.routes.values()]
    }
  }

  /**
   * Delivers a local raw-bytes loopback payload on a topic
   * @param topic the topic
   * @param copy cloned payload bytes
   */
  public dispatchLocalBytes(topic: string, copy: Uint8Array): void {
    if (!this.isClosed()) this.routes.get(topic)?.listener(copy, this.id)
  }

  /**
   * Clears relayer and raw bytes routes
   */
  public clear(): void {
    this.relayer = null
    this.routes.clear()
    this.routeList = []
  }

  /**
   * The topic and payload size as they go in front of a relayed payload
   * @param topic the topic
   * @param size payload bytes
   */
  public headFor(topic: string, size: number): Uint8Array {
    let head: Uint8Array | undefined
    if (topic === this.relayTopic && this.relayHead.length > 0) {
      head = this.relayHead
    } else {
      head = this.heads.get(topic)
      if (head === undefined) {
        const name = RelayWire.encoder.encode(topic)
        if (name.length > 0xffff) throw new RangeError('Topic is too long')

        head = new Uint8Array(name.length + 6)
        head[0] = name.length >>> 8
        head[1] = name.length & 0xff
        head.set(name, 2)
        if (this.heads.size >= RelayWire.headLimit) this.heads.clear()

        this.heads.set(topic, head)
      }

      this.relayTopic = topic
      this.relayHead = head
    }

    const at = head.length - 4
    head[at] = size >>> 24
    head[at + 1] = (size >>> 16) & 0xff
    head[at + 2] = (size >>> 8) & 0xff
    head[at + 3] = size & 0xff
    return head
  }

  /**
   * Adds one relayed record to a connection's open frame
   * @param peer the connection
   * @param head topic and size
   * @param bytes the payload
   * @param size bytes of both
   */
  public append(
    peer: LinkPeer,
    head: Uint8Array,
    bytes: Uint8Array,
    size: number,
  ): void {
    this.framer.frameMessages(peer)
    if ((peer.relayed?.readableBytes ?? 0) + size > LinkFramer.relayLimit + 1) {
      this.framer.frameRelay(peer)
    }

    let relayed = peer.relayed
    if (relayed === null) {
      const spare = peer.spareRelayed
      if (spare !== null) {
        peer.spareRelayed = null
        if (
          peer.channel !== null &&
          peer.channel.pendingBytes === 0 &&
          spare.capacity >= size + 3
        ) {
          spare.clear()
          relayed = spare
        }
      }

      if (relayed === null) {
        const capacity = Math.max(peer.relayCapacity, size + 3)
        relayed = ByteBuf.allocate(
          capacity,
          Math.max(ByteBuf.defaultMaxCapacity, size + 3),
        )
      }

      peer.relayed = relayed
    }

    if (relayed.readableBytes === 0) {
      relayed.writeUint8(LinkFramer.relayKind)
      relayed.writeUint16(this.id)
    }

    relayed.writeBytes(head).writeBytes(bytes)
  }

  /**
   * Hands relayed records from a frame to the listener
   * @param body the frame without its kind
   */
  public unpack(body: Uint8Array): void {
    if (this.isClosed() || body.length < 2) return

    const relayer = this.relayer
    const from = ((body[0] ?? 0) << 8) | (body[1] ?? 0)
    let at = 2
    while (at + 6 <= body.length) {
      const named = ((body[at] ?? 0) << 8) | (body[at + 1] ?? 0)
      const sized = at + 2 + named
      if (sized + 4 > body.length) return

      const size =
        (((body[sized] ?? 0) << 24) |
          ((body[sized + 1] ?? 0) << 16) |
          ((body[sized + 2] ?? 0) << 8) |
          (body[sized + 3] ?? 0)) >>>
        0
      const start = sized + 4
      if (start + size > body.length) return

      this.tally.received += 1
      const route =
        this.routeList.length === 0 ? null : this.routeAt(body, at + 2, named)
      const payload = body.slice(start, start + size)
      try {
        if (route !== null) route.listener(payload, from)
        else relayer?.(this.topicAt(body, at + 2, named), payload, from)
      } catch (error) {
        this.logger.warn({ err: error, from }, 'Shard listener failed')
      }

      at = start + size
    }
  }

  /**
   * Who hears the topic written at one place of a frame, or null
   * @param body the frame
   * @param start where the topic begins
   * @param size its length in bytes
   */
  private routeAt(
    body: Uint8Array,
    start: number,
    size: number,
  ): BytesRoute | null {
    for (const route of this.routeList) {
      const name = route.name
      if (name.length === size && RelayWire.matches(name, body, start, size)) {
        return route
      }
    }

    return null
  }

  /**
   * Reads a topic out of a frame
   * @param body the frame
   * @param start where the topic begins
   * @param size its length in bytes
   */
  private topicAt(body: Uint8Array, start: number, size: number): string {
    const known = this.heardBytes
    if (known.length === size && RelayWire.matches(known, body, start, size)) {
      return this.heardTopic
    }

    let hash = 0x811c9dc5
    for (let index = 0; index < size; index++) {
      hash = Math.imul(hash ^ (body[start + index] ?? 0), 0x01000193)
    }

    const cached = this.heardCache.get(hash)
    if (
      cached?.bytes.length === size &&
      RelayWire.matches(cached.bytes, body, start, size)
    ) {
      this.heardBytes = cached.bytes
      this.heardTopic = cached.name
      return cached.name
    }

    const name = Runtime.current.bytes.utf8Slice(body, start, start + size)
    const copy = body.slice(start, start + size)
    if (this.heardCache.size >= RelayWire.headLimit) this.heardCache.clear()

    this.heardCache.set(hash, { bytes: copy, name })
    this.heardBytes = copy
    this.heardTopic = name
    return name
  }

  /**
   * Whether a slice of bytes matches a cached byte array
   * @param expected cached bytes
   * @param body source buffer
   * @param start offset in body
   * @param size bytes to compare
   */
  private static matches(
    expected: Uint8Array,
    body: Uint8Array,
    start: number,
    size: number,
  ): boolean {
    for (let index = 0; index < size; index++) {
      if (expected[index] !== body[start + index]) return false
    }

    return true
  }
}
