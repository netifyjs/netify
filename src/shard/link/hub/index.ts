import type { Channel } from '../../../channel/index.ts'
import { Cluster } from '../../../cluster/index.ts'
import { ConsoleLogger, type Logger } from '../../../logger/index.ts'
import { LinkCipher } from '../../cipher/index.ts'
import type { ShardMessage } from '../../envelope/index.ts'
import { LinkHandshake } from '../../handshake/index.ts'
import type { Discovery, ShardPeer } from '../../member/index.ts'
import { LinkBatch } from '../batch/index.ts'
import type { ShardBytesListener } from '../bytes/index.ts'
import { LinkDiscovery } from '../cluster/index.ts'
import type { ShardFence } from '../fence/index.ts'
import { LinkContext } from '../context/index.ts'
import { LinkFramer } from '../framer/index.ts'
import { LinkGate } from '../gate/index.ts'
import { LinkHandoff } from '../handoff/index.ts'
import type { ShardMembership } from '../membership/index.ts'
import { ShardReceiver } from '../receiver/index.ts'
import type { ShardRelay } from '../relay/index.ts'
import type { ShardResponder } from '../responder/index.ts'
import { LinkRpc } from '../rpc/index.ts'
import { LinkServer } from '../socket/index.ts'
import type { LinkTally } from '../tally/index.ts'
import { PeerTransport } from '../transport/index.ts'
import type { ShardWatcher } from '../watcher/index.ts'
import { RelayWire } from '../wire/index.ts'

/**
 * Hears that the link on this shard closed
 */
export type ShardClosed = () => void

/**
 * Called with a message from another shard
 */
export type ShardListener = (data: unknown, from: number) => void

/**
 * Settings for ShardLink
 */
export type ShardLinkOptions = {
  /**
   * This shard, the cluster worker id by default
   */
  readonly id?: number

  /**
   * Every shard's address by id, Unix sockets for the local cluster by default
   */
  readonly peers?: readonly ShardPeer[]

  /**
   * Finds shards as they come and go, in place of peers
   */
  readonly discovery?: Discovery

  /**
   * Where other shards reach this one, needed with discovery
   */
  readonly address?: ShardPeer

  /**
   * Where this shard listens, the address by default
   */
  readonly bind?: ShardPeer

  /**
   * Milliseconds between discovery checks, 1000 by default
   */
  readonly refresh?: number

  /**
   * How long a request waits for its reply in milliseconds, 5000 by default
   */
  readonly timeout?: number

  /**
   * How long a handed off player waits to be claimed in milliseconds, 30000 by default
   */
  readonly handoffTimeout?: number

  /**
   * Biggest message in bytes, 16 MiB by default
   */
  readonly maxMessageSize?: number

  /**
   * Unsent bytes a shard may have waiting, 16 MiB by default
   */
  readonly maxBacklog?: number

  /**
   * Secret other shards must prove
   */
  readonly secret?: string | Uint8Array

  /**
   * Allows remote links without a secret
   */
  readonly insecure?: boolean

  /**
   * Where listener failures go, the console by default
   */
  readonly logger?: Logger
}

/**
 * Counts since the link opened
 */
export type ShardLinkStats = {
  /**
   * Messages sent to other shards
   */
  readonly sent: number

  /**
   * Messages that came in from other shards
   */
  readonly received: number

  /**
   * Requests made
   */
  readonly requests: number

  /**
   * Requests that failed or timed out
   */
  readonly failures: number

  /**
   * Connections made to other shards
   */
  readonly connects: number

  /**
   * Connections to other shards that were lost
   */
  readonly drops: number

  /**
   * Sends dropped for a slow or unreachable shard
   */
  readonly shed: number

  /**
   * Incoming connections turned away
   */
  readonly refused: number

  /**
   * Players handed off
   */
  readonly handoffs: number

  /**
   * Handed off players who arrived
   */
  readonly claimed: number

  /**
   * Handed off players taken back
   */
  readonly recalled: number

  /**
   * Handed off players nobody claimed in time
   */
  readonly expired: number

  /**
   * Handed off players still here
   */
  readonly departing: number
}

/**
 * Sends messages, requests and players between shards over direct connections
 * @class
 */
export class ShardLink {
  /**
   * Topic a new shard takes a handed off player on
   */
  public static readonly claimTopic: string = LinkHandoff.claimTopic

  /**
   * Topic a new shard confirms a player's arrival on
   */
  public static readonly settledTopic: string = LinkHandoff.settledTopic

  /**
   * Topic a shard names its process on
   */
  public static readonly instanceTopic: string = LinkHandoff.instanceTopic

  /**
   * Ids run from 0 up to this
   */
  public static readonly maxShards: number = 1024

  /**
   * Longest timeout a timer takes, in milliseconds
   */
  private static readonly maxTimeout: number = 2_147_483_647

  /**
   * This shard
   */
  public readonly id: number

  /**
   * What every part of the link shares
   */
  private readonly context: LinkContext

  /**
   * Running totals
   */
  private readonly tally: LinkTally

  /**
   * Where this shard listens, or null for a lone shard
   */
  private readonly own: ShardPeer | null

  /**
   * Unsent bytes a shard may have waiting
   */
  private readonly maxBacklog: number

  /**
   * Checks shard secrets, or null
   */
  private readonly handshake: LinkHandshake | null

  /**
   * Caps connections still proving themselves
   */
  private readonly gate: LinkGate

  /**
   * Whether remote links may skip the secret
   */
  private readonly insecure: boolean

  /**
   * Cluster membership, discovery polling and fencing
   */
  private readonly cluster: LinkDiscovery

  /**
   * Incoming socket listener and Unix socket lifecycle
   */
  private readonly server: LinkServer

  /**
   * Outbound frame serialiser and flusher
   */
  private readonly framer: LinkFramer

  /**
   * Relayed byte record encoder and dispatcher
   */
  private readonly wire: RelayWire

  /**
   * Listeners, responders and request correlation
   */
  private readonly rpc: LinkRpc

  /**
   * Outgoing peer connections and flush loop
   */
  private readonly transport: PeerTransport

  /**
   * Player handoff, claim, recall and drain
   */
  private readonly handoffs: LinkHandoff

  /**
   * Hears about the link closing
   */
  private readonly closers: Set<ShardClosed>

  /**
   * Sets up a link, use open to start listening
   * @param options id, peers and timeouts
   * @param id this shard
   * @param instance names this process
   */
  private constructor(options: ShardLinkOptions, id: number, instance: string) {
    const discovery = options.discovery ?? null
    const listed = options.peers ?? LinkServer.localPeers()
    const initialPeers = new Map<number, ShardPeer>(
      discovery === null ? listed.entries() : [],
    )
    if (discovery !== null && options.address !== undefined) {
      initialPeers.set(id, options.address)
    }

    const own =
      discovery === null
        ? (initialPeers.get(id) ?? null)
        : (options.bind ?? options.address ?? null)
    const localDirectory =
      discovery === null &&
      options.peers === undefined &&
      Cluster.clusterId !== null
        ? LinkServer.localDirectoryFor(Cluster.clusterId)
        : null
    const logger = options.logger ?? new ConsoleLogger()
    const timeout = options.timeout ?? 5000
    const handoffTimeout = options.handoffTimeout ?? 30000
    const maxMessageSize = options.maxMessageSize ?? 16 * 1024 * 1024
    const maxBacklog = options.maxBacklog ?? 16 * 1024 * 1024
    const handshake = ShardLink.handshakeFor(options)
    const gate = new LinkGate(
      maxMessageSize + 5 + LinkCipher.overhead,
      ShardLink.maxShards,
    )
    const context = new LinkContext(
      id,
      instance,
      timeout,
      maxMessageSize,
      logger,
    )

    this.id = id
    this.context = context
    this.tally = context.tally
    this.own = own
    this.maxBacklog = maxBacklog
    this.handshake = handshake
    this.gate = gate
    this.insecure = options.insecure ?? false
    this.closers = new Set<ShardClosed>()

    this.server = new LinkServer(own, localDirectory, instance)
    this.rpc = new LinkRpc(context, (message: ShardMessage): boolean =>
      this.post(message),
    )
    this.framer = new LinkFramer(
      context,
      (requestId: number, reason: string): void => {
        this.rpc.failRequest(requestId, reason)
      },
    )
    this.wire = new RelayWire(context, this.framer)
    this.cluster = new LinkDiscovery(
      context,
      discovery,
      initialPeers,
      options.refresh ?? 1000,
      (shard: number): void => {
        this.transport.disconnect(shard)
      },
      (message: ShardMessage): boolean => this.post(message),
      (message: ShardMessage, reason: string): void => {
        this.shed(message, reason)
      },
    )
    this.transport = new PeerTransport(
      context,
      maxBacklog,
      handshake,
      gate,
      this.framer,
      (shard: number): ShardPeer | undefined => this.cluster.addressOf(shard),
      (shard: number, reason: string): void => {
        this.rpc.failShard(shard, reason)
      },
    )
    this.handoffs = new LinkHandoff(
      context,
      handoffTimeout,
      (shard: number): boolean => this.has(shard),
      <T>(shard: number, topic: string, data: unknown): Promise<T> =>
        this.request<T>(shard, topic, data),
      (shard: number, topic: string, data: unknown): boolean =>
        this.send(shard, topic, data),
    )

    this.rpc.handle(
      ShardLink.claimTopic,
      (claim: unknown, from: number): Uint8Array | null =>
        this.handoffs.take(claim, from),
    )
    this.rpc.handle(
      ShardLink.instanceTopic,
      (): string => this.context.instance,
    )
    this.rpc.on(
      ShardLink.settledTopic,
      (token: unknown, from: number): void => {
        this.handoffs.settled(String(token), from)
      },
    )
  }

  /**
   * Starts listening for other shards
   * @param options id, peers and timeouts
   */
  public static async open(options: ShardLinkOptions = {}): Promise<ShardLink> {
    const early = ShardLink.optionsRefusal(options)
    if (early !== null) throw new RangeError(early)

    const instance = crypto.randomUUID()
    const discovery = options.discovery ?? null
    const id =
      discovery === null
        ? (options.id ?? Cluster.workerId ?? 0)
        : await ShardLink.join(discovery, options, instance)

    const link = new ShardLink(options, id, instance)
    try {
      const reason = link.refusal()
      if (reason !== null) throw new RangeError(reason)

      await link.listen()
      await link.cluster.start()
    } catch (error) {
      await link.close()
      throw error
    }

    return link
  }

  /**
   * Listens on a topic, replacing any listener before it
   * @param topic the topic
   * @param listener gets the data and the sending shard
   */
  public on(topic: string, listener: ShardListener): this {
    this.rpc.on(topic, listener)
    return this
  }

  /**
   * Names this process, new on every start
   */
  public get process(): string {
    return this.context.instance
  }

  /**
   * Ids of every shard in order, this one included
   */
  public get members(): readonly number[] {
    return this.cluster.members
  }

  /**
   * How many shards there are right now, this one included
   */
  public get count(): number {
    return this.cluster.count
  }

  /**
   * Whether a shard is part of the cluster
   * @param shard the id
   */
  public has(shard: number): boolean {
    return this.cluster.has(shard)
  }

  /**
   * Link protocol agreed with a shard, or null
   * @param shard the id
   */
  public versionOf(shard: number): number | null {
    return this.transport.versionOf(shard)
  }

  /**
   * Whether shards come and go through discovery
   */
  public get isDynamic(): boolean {
    return this.cluster.isDynamic
  }

  /**
   * Milliseconds a shard that left may still serve, 0 without discovery
   */
  public get grace(): number {
    return this.cluster.grace
  }

  /**
   * Whether this shard lost its place in the cluster
   */
  public get isFenced(): boolean {
    return this.cluster.isFenced
  }

  /**
   * Calls back for each shard that joins
   * @param listener told the new id
   */
  public onJoin(listener: ShardMembership): this {
    this.cluster.onJoin(listener)
    return this
  }

  /**
   * Stops calling a join listener
   * @param listener one given to onJoin
   */
  public offJoin(listener: ShardMembership): this {
    this.cluster.offJoin(listener)
    return this
  }

  /**
   * Calls back for each shard that leaves
   * @param listener told the id that left
   */
  public onLeave(listener: ShardMembership): this {
    this.cluster.onLeave(listener)
    return this
  }

  /**
   * Stops calling a leave listener
   * @param listener one given to onLeave
   */
  public offLeave(listener: ShardMembership): this {
    this.cluster.offLeave(listener)
    return this
  }

  /**
   * Calls back if this shard loses its place and must stop serving
   * @param listener told once
   */
  public onFence(listener: ShardFence): this {
    this.cluster.onFence(listener)
    return this
  }

  /**
   * Stops calling a fence listener
   * @param listener one given to onFence
   */
  public offFence(listener: ShardFence): this {
    this.cluster.offFence(listener)
    return this
  }

  /**
   * Calls back once as the link closes
   * @param listener called before connections drop
   */
  public onClose(listener: ShardClosed): this {
    this.closers.add(listener)
    return this
  }

  /**
   * Stops telling a listener about the link closing
   * @param listener one given to onClose
   */
  public offClose(listener: ShardClosed): this {
    this.closers.delete(listener)
    return this
  }

  /**
   * Counts since the link opened
   */
  public get stats(): ShardLinkStats {
    return { ...this.tally, departing: this.handoffs.departingCount }
  }

  /**
   * False after close
   */
  public get isOpen(): boolean {
    return !this.context.isClosed
  }

  /**
   * Whether a topic has a listener
   * @param topic name to look up
   */
  public listens(topic: string): boolean {
    return this.rpc.listens(topic)
  }

  /**
   * Stops listening on a topic
   * @param topic the topic
   */
  public off(topic: string): this {
    this.rpc.off(topic)
    return this
  }

  /**
   * Hears everything other shards relay here, replacing any listener before it
   * @param listener called once per record
   */
  public onRelay(listener: ShardRelay): this {
    this.wire.onRelay(listener)
    return this
  }

  /**
   * Stops hearing relayed records
   */
  public offRelay(): this {
    this.wire.offRelay()
    return this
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
  public onBytes(topic: string, listener: ShardBytesListener): this {
    this.wire.onBytes(topic, listener)
    return this
  }

  /**
   * Stops hearing raw bytes on a topic
   * @param topic the topic
   */
  public offBytes(topic: string): this {
    this.wire.offBytes(topic)
    return this
  }

  /**
   * Calls back each time a connection to another shard is lost
   * @param watcher told which shard
   */
  public watch(watcher: ShardWatcher): this {
    this.transport.watch(watcher)
    return this
  }

  /**
   * Stops calling a watcher
   * @param watcher one given to watch
   */
  public unwatch(watcher: ShardWatcher): this {
    this.transport.unwatch(watcher)
    return this
  }

  /**
   * Answers requests on a topic, replacing any responder before it
   * @param topic the topic
   * @param responder returns the reply or a promise of it
   */
  public handle(topic: string, responder: ShardResponder): this {
    this.rpc.handle(topic, responder)
    return this
  }

  /**
   * Stops answering requests on a topic
   * @param topic the topic
   */
  public unhandle(topic: string): this {
    this.rpc.unhandle(topic)
    return this
  }

  /**
   * Sends a message to one shard, false if it was dropped
   * @param shard the target
   * @param topic the topic
   * @param data anything structured clone can copy
   */
  public send(shard: number, topic: string, data: unknown): boolean {
    this.check(shard)

    return this.post({
      kind: 'send',
      from: this.id,
      to: shard,
      topic,
      id: 0,
      data,
      error: null,
    })
  }

  /**
   * Sends a message to every other shard and counts the ones it went to
   * @param topic the topic
   * @param data anything structured clone can copy
   */
  public broadcast(topic: string, data: unknown): number {
    if (this.context.isClosed) throw new Error('Link is closed')

    let reached = 0
    for (const shard of this.cluster.members) {
      if (shard === this.id) continue

      const queued = this.post({
        kind: 'send',
        from: this.id,
        to: shard,
        topic,
        id: 0,
        data,
        error: null,
      })
      if (queued) reached += 1
    }

    return reached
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
      if (shard === this.id) continue
      const peer = this.transport.connect(shard)
      if (peer === null || this.transport.isBacked(peer, size)) {
        this.tally.shed += 1
        continue
      }

      this.tally.sent += 1
      this.wire.append(peer, head, bytes, size)
      this.transport.mark(peer)
    }
  }

  /**
   * Sends raw bytes to one shard after everything sent before, false if they were dropped
   * @param shard the target
   * @param topic the topic
   * @param bytes the payload
   */
  public sendBytes(shard: number, topic: string, bytes: Uint8Array): boolean {
    this.check(shard)

    const head = this.wire.headFor(topic, bytes.length)
    const size = head.length + bytes.length
    if (size + 2 > this.context.maxMessageSize) {
      throw new RangeError('Message is too large')
    }

    if (shard === this.id) {
      const copy = bytes.slice()
      queueMicrotask((): void => {
        this.wire.dispatchLocalBytes(topic, copy)
      })
      return true
    }

    const peer = this.transport.connect(shard)
    if (peer === null || this.transport.isBacked(peer, size)) {
      this.tally.shed += 1
      return false
    }

    this.tally.sent += 1
    this.wire.append(peer, head, bytes, size)
    this.transport.mark(peer)
    return true
  }

  /**
   * Asks one shard something and waits for its reply
   * @param shard the target
   * @param topic the topic
   * @param data anything structured clone can copy
   * @param timeout milliseconds to wait, the link's own by default
   */
  public request<T>(
    shard: number,
    topic: string,
    data: unknown,
    timeout: number = this.context.timeout,
  ): Promise<T> {
    this.check(shard)
    if (!(timeout > 0 && timeout <= ShardLink.maxTimeout)) {
      throw new RangeError('Timeout is invalid')
    }

    return this.rpc.request<T>(shard, topic, data, timeout)
  }

  /**
   * Keeps a player's state for another shard to claim and returns their token
   * @param shard the new shard
   * @param state anything structured clone can copy
   */
  public handoff(shard: number, state: unknown): string {
    this.check(shard)
    return this.handoffs.handoff(shard, state)
  }

  /**
   * Takes a handed off player from their old shard, or null
   * @param token from handoff
   */
  public claim<T>(token: string): Promise<T | null> {
    return this.handoffs.claim<T>(token)
  }

  /**
   * Takes back a player who never arrived, or null
   * @param token from handoff
   */
  public recall<T>(token: string): Promise<T | null> {
    return this.handoffs.recall<T>(token)
  }

  /**
   * Waits for every handoff to leave
   */
  public drain(): Promise<void> {
    return this.handoffs.drain()
  }

  /**
   * Handles a frame that came in from another shard
   * @param kind what the frame carries
   * @param body the frame without its kind
   */
  public accept(kind: number, body: Uint8Array): void {
    if (kind === LinkFramer.relayKind) {
      this.wire.unpack(body)
      return
    }

    if (kind === LinkFramer.flatKind) {
      const flat = this.rpc.flatOf(body)
      if (flat === null) return

      if (flat.length > LinkBatch.lead) {
        this.transport.clearRetry(flat[0] as number)
      }

      this.rpc.deliverFlat(flat)
      return
    }

    if (kind !== LinkFramer.messageKind) {
      this.context.logger.warn({ kind }, 'Shard frame kind is unknown')
      return
    }

    const messages = this.rpc.batchOf(body, false)
    if (messages === null) return

    const from = messages[0]?.from
    if (from !== undefined) this.transport.clearRetry(from)

    for (const message of messages) this.rpc.deliver(message)
  }

  /**
   * Handles a message that came in from another shard
   * @param message what was decoded
   */
  public deliver(message: ShardMessage): void {
    this.rpc.deliver(message)
  }

  /**
   * Stops listening, drops connections and fails every waiting request
   */
  public async close(): Promise<void> {
    if (this.context.isClosed) return

    this.transport.flushNow()
    this.context.close()
    for (const listener of [...this.closers]) listener()
    this.closers.clear()
    this.cluster.stop()
    this.rpc.close()
    this.handoffs.close()
    this.wire.clear()
    await this.transport.close()
    await this.server.close()
    await this.cluster.leave()
  }

  /**
   * Checks options that matter before joining
   * @param options what the caller passed in
   */
  private static optionsRefusal(options: ShardLinkOptions): string | null {
    const refresh = options.refresh ?? 1000
    if (!Number.isInteger(refresh) || refresh < 10) return 'Refresh is invalid'
    if (options.discovery === undefined) return null
    if (options.peers !== undefined) return 'Peers and discovery are both set'
    if (options.address === undefined) return 'Address is missing'

    return null
  }

  /**
   * Takes a place in the cluster
   * @param discovery where the cluster is kept
   * @param options id and address
   * @param instance names this process
   */
  private static join(
    discovery: Discovery,
    options: ShardLinkOptions,
    instance: string,
  ): Promise<number> {
    return discovery.join({
      id: options.id ?? null,
      address: options.address ?? { unix: '' },
      instance,
      limit: ShardLink.maxShards,
    })
  }

  /**
   * The handshake for a link's secret, or null
   * @param options link settings
   */
  private static handshakeFor(options: ShardLinkOptions): LinkHandshake | null {
    const secret = options.secret ?? Cluster.secret
    if (secret === null) return null
    if (secret.length === 0) throw new RangeError('Secret is empty')

    return new LinkHandshake(secret)
  }

  /**
   * Checks the id, peers and message size
   */
  private refusal(): string | null {
    if (!Number.isInteger(this.id) || this.id < 0) return 'Shard is invalid'
    if (this.id >= ShardLink.maxShards) return 'Shard is invalid'
    if (this.cluster.peerCount > ShardLink.maxShards) return 'Too many shards'
    if (this.cluster.peerCount > 0 && !this.cluster.hasAddress(this.id)) {
      return 'Shard is invalid'
    }

    if (
      !Number.isInteger(this.context.maxMessageSize) ||
      this.context.maxMessageSize < 1
    ) {
      return 'Message size is invalid'
    }

    if (!Number.isInteger(this.maxBacklog) || this.maxBacklog < 1) {
      return 'Backlog is invalid'
    }

    if (this.handshake === null && !this.insecure && this.exposed()) {
      return 'Secret is missing'
    }

    return null
  }

  /**
   * Whether any shard is reachable remotely
   */
  private exposed(): boolean {
    if (this.cluster.isDynamic) return true
    if (
      this.own !== null &&
      'hostname' in this.own &&
      !LinkServer.isLoopback(this.own.hostname)
    ) {
      return true
    }

    return [...this.cluster.addresses()].some(
      (peer: ShardPeer): boolean =>
        'hostname' in peer && !LinkServer.isLoopback(peer.hostname),
    )
  }

  /**
   * Binds this shard's incoming listener
   */
  private listen(): Promise<void> {
    return this.server.listen(ShardLink.maxShards, (channel: Channel): void => {
      this.transport.frame(channel)
      channel.pipeline.addLast<ShardReceiver>(
        'shard',
        new ShardReceiver(
          (kind: number, body: Uint8Array): void => {
            this.accept(kind, body)
          },
          this.handshake,
          this.context.timeout,
          this.transport.sealedTo(this.id),
          (): void => {
            this.tally.refused += 1
          },
          this.gate,
        ),
      )
    })
  }

  /**
   * Throws for a shard outside the link
   * @param shard the target
   */
  private check(shard: number): void {
    if (this.context.isClosed) throw new Error('Link is closed')
    if (!Number.isInteger(shard) || shard < 0 || shard >= ShardLink.maxShards) {
      throw new RangeError('Shard is invalid')
    }
  }

  /**
   * Queues a message for its shard or delivers it here, false if it was dropped
   * @param message the message
   */
  private post(message: ShardMessage): boolean {
    if (message.to === this.id) {
      queueMicrotask((): void => {
        this.rpc.deliver(message)
      })
      return true
    }

    const peer = this.transport.connect(message.to)
    if (peer === null) {
      if (this.cluster.hold(message)) return true

      this.shed(message, LinkRpc.down)
      return false
    }

    if (this.transport.isBacked(peer, 0)) {
      this.shed(message, 'Link is full')
      return false
    }

    this.tally.sent += 1
    this.framer.frameRelay(peer)
    peer.queue.push(message)
    this.transport.mark(peer)

    return true
  }

  /**
   * Drops a message, failing it if it's a request
   * @param message what couldn't go
   * @param reason what a waiting request is told
   */
  private shed(message: ShardMessage, reason: string): void {
    this.tally.shed += 1
    if (message.kind === 'request') this.rpc.failRequest(message.id, reason)
  }
}
