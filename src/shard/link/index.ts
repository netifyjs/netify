import { rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { deserialize, serialize } from 'bun:jsc'

import { Bootstrap } from '../../bootstrap/client/index.ts'
import { ServerBootstrap } from '../../bootstrap/server/index.ts'
import type { ByteBuf } from '../../buffer/index.ts'
import type { Channel } from '../../channel/index.ts'
import type { HandlerContext } from '../../channel/context/index.ts'
import { InboundHandlerAdapter } from '../../channel/handler/inbound/index.ts'
import type { ServerChannel } from '../../channel/server/index.ts'
import { Cluster } from '../../cluster/index.ts'
import { LengthFieldBasedFrameDecoder } from '../../codec/length/index.ts'
import { LengthFieldPrepender } from '../../codec/prepender/index.ts'
import type { ShardMessage } from '../envelope/index.ts'
import { LinkCipher } from '../cipher/index.ts'
import { LinkHandshake } from '../handshake/index.ts'

/**
 * Called with a message from another shard
 */
export type ShardListener = (data: unknown, from: number) => void

/**
 * Answers a request from another shard
 */
export type ShardResponder = (data: unknown, from: number) => unknown

/**
 * Where a shard listens for other shards, over TCP or a Unix socket
 */
export type ShardPeer =
  | {
      /**
       * Host name or IP
       */
      readonly hostname: string

      /**
       * Port
       */
      readonly port: number
    }
  | {
      /**
       * Socket path
       */
      readonly unix: string
    }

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
   * Secret other shards must prove
   */
  readonly secret?: string | Uint8Array

  /**
   * Allows remote links without a secret
   */
  readonly insecure?: boolean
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
 * Running totals behind the stats
 */
type Tally = Record<Exclude<keyof ShardLinkStats, 'departing'>, number>

/**
 * A request waiting for its reply
 */
type Waiting = {
  /**
   * Settles the request
   */
  readonly resolvers: PromiseWithResolvers<unknown>

  /**
   * Shard it went to
   */
  readonly shard: number

  /**
   * Timer that fails a late reply
   */
  readonly timer: Timer
}

/**
 * A handed off player nobody has claimed yet
 */
type Departure = {
  /**
   * Their state as it was at the handoff
   */
  readonly bytes: Uint8Array

  /**
   * The only shard allowed to take them
   */
  readonly shard: number

  /**
   * The process that took them, or null
   */
  taker: string | null

  /**
   * Drops them if nobody claims in time
   */
  readonly timer: Timer
}

/**
 * What a new shard sends to take a player
 */
type Claim = {
  /**
   * From handoff
   */
  readonly token: string

  /**
   * The process asking
   */
  readonly instance: string
}

/**
 * A connection to another shard, or one being made
 */
type Peer = {
  /**
   * The channel, or null
   */
  channel: Channel | null

  /**
   * Messages waiting to go out together
   */
  queue: ShardMessage[]

  /**
   * Seals frames to this shard, or null
   */
  cipher: LinkCipher | null
}

/**
 * Passes frames from other shards to the link
 * @class
 */
class ShardReceiver extends InboundHandlerAdapter<ByteBuf> {
  /**
   * The link
   */
  private readonly link: ShardLink

  /**
   * Checks diallers' secrets, or null
   */
  private readonly handshake: LinkHandshake | null

  /**
   * Milliseconds the dialler gets to prove itself
   */
  private readonly timeout: number

  /**
   * Whether frames get sealed
   */
  private readonly sealed: boolean

  /**
   * Called on a refused connection
   */
  private readonly refused: () => void

  /**
   * Opens the dialler's frames, or null
   */
  private cipher: LinkCipher | null

  /**
   * Dialler's nonce, or null
   */
  private dialled: Uint8Array | null

  /**
   * Nonce this side answered with, or null
   */
  private answered: Uint8Array | null

  /**
   * Whether the dialler is trusted
   */
  private trusted: boolean

  /**
   * Handshake deadline, or null
   */
  private timer: Timer | null

  /**
   * Guards one incoming connection
   * @param link where messages go
   * @param handshake checks the secret, or null
   * @param timeout milliseconds the dialler gets
   * @param sealed whether to seal frames
   * @param refused called on refusal
   */
  public constructor(
    link: ShardLink,
    handshake: LinkHandshake | null,
    timeout: number,
    sealed: boolean,
    refused: () => void,
  ) {
    super()

    this.link = link
    this.handshake = handshake
    this.timeout = timeout
    this.sealed = sealed
    this.refused = refused
    this.cipher = null
    this.dialled = null
    this.answered = null
    this.trusted = false
    this.timer = null
  }

  /**
   * Starts the handshake clock
   * @param context the new connection
   */
  public override channelActive(context: HandlerContext): Promise<void> {
    if (!this.trusted) {
      this.timer = setTimeout((): void => {
        this.refuse(context, 'Link was refused')
      }, this.timeout)
      this.timer.unref()
    }

    return context.fireChannelActive()
  }

  /**
   * Stops the clock
   * @param context the closed connection
   */
  public override channelInactive(context: HandlerContext): Promise<void> {
    this.settle()

    return context.fireChannelInactive()
  }

  /**
   * Passes on messages from a trusted dialler
   * @param context the connection
   * @param frame incoming bytes
   */
  public override channelRead(context: HandlerContext, frame: ByteBuf): void {
    const bytes = frame.toUint8Array()
    if (!this.trusted) {
      this.greet(context, bytes)
      return
    }

    const opened = this.cipher === null ? bytes : this.cipher.open(bytes)
    if (opened === null) {
      this.refuse(context, 'Link was refused')
      return
    }

    const messages = deserialize(opened) as ShardMessage[]
    for (const message of messages) this.link.deliver(message)
  }

  /**
   * Reads the next handshake frame
   * @param context the connection
   * @param bytes the frame
   */
  private greet(context: HandlerContext, bytes: Uint8Array): void {
    const handshake = this.handshake

    if (this.dialled === null || this.answered === null) {
      const dialled = LinkHandshake.readHello(bytes)
      if (dialled === null) {
        this.refuse(context, 'Link version does not match')
        return
      }

      if (handshake === null) {
        context.writeAndFlushSync(LinkHandshake.welcome())
        this.trusted = true
        this.settle()
        return
      }

      this.dialled = dialled
      this.answered = LinkHandshake.nonce()
      context.writeAndFlushSync(handshake.challenge(dialled, this.answered))
      return
    }

    if (handshake?.accepts(bytes, this.dialled, this.answered) !== true) {
      this.refuse(context, 'Secret does not match')
      return
    }

    if (this.sealed) {
      this.cipher = handshake.cipher(this.dialled, this.answered)
    }

    this.trusted = true
    this.settle()
  }

  /**
   * Tells a dialler why it's turned away and hangs up
   * @param context the connection
   * @param reason what the dialler is told
   */
  private refuse(context: HandlerContext, reason: string): void {
    this.settle()
    this.refused()
    context.writeAndFlushSync(LinkHandshake.refusal(reason))
    void context.close()
  }

  /**
   * Clears the handshake clock
   */
  private settle(): void {
    if (this.timer === null) return

    clearTimeout(this.timer)
    this.timer = null
  }
}

/**
 * Dialler side of the shard handshake
 * @class
 */
class ShardDialler extends InboundHandlerAdapter<ByteBuf> {
  /**
   * Signs and checks proofs, or null
   */
  private readonly handshake: LinkHandshake | null

  /**
   * Whether frames are sealed after the handshake
   */
  private readonly sealed: boolean

  /**
   * Called with the frame cipher once the other shard is trusted
   */
  private readonly ready: (cipher: LinkCipher | null) => void

  /**
   * Called with the reason if the other shard can't be used
   */
  private readonly failed: (reason: string) => void

  /**
   * Our nonce
   */
  private readonly dialled: Uint8Array

  /**
   * Set once the other shard has proved itself
   */
  private trusted: boolean

  /**
   * Picks a nonce
   * @param handshake signs and checks proofs, or null
   * @param sealed whether frames are sealed after the handshake
   * @param ready called with the frame cipher once the other shard is trusted
   * @param failed called with the reason if it can't be used
   */
  public constructor(
    handshake: LinkHandshake | null,
    sealed: boolean,
    ready: (cipher: LinkCipher | null) => void,
    failed: (reason: string) => void,
  ) {
    super()

    this.handshake = handshake
    this.sealed = sealed
    this.ready = ready
    this.failed = failed
    this.dialled = LinkHandshake.nonce()
    this.trusted = false
  }

  /**
   * The frame that opens the handshake
   */
  public get hello(): Uint8Array {
    return LinkHandshake.hello(this.dialled)
  }

  /**
   * Checks the listener's answer and sends our proof
   * @param context the connection
   * @param frame the listener's answer
   */
  public override channelRead(context: HandlerContext, frame: ByteBuf): void {
    const bytes = frame.toUint8Array()
    const refusal = LinkHandshake.readRefusal(bytes)
    if (refusal !== null) {
      this.failed(refusal)
      return
    }

    if (this.trusted) return

    const cipher = this.answer(context, bytes)
    if (cipher === undefined) {
      this.failed('Secret does not match')
      return
    }

    this.trusted = true
    this.ready(cipher)
  }

  /**
   * Proves this shard if asked, giving the frame cipher or null
   * @param context the connection
   * @param bytes the listener's answer
   */
  private answer(
    context: HandlerContext,
    bytes: Uint8Array,
  ): LinkCipher | null | undefined {
    const handshake = this.handshake
    const welcomed = LinkHandshake.isWelcome(bytes)
    if (handshake === null) return welcomed ? null : undefined
    if (welcomed) return undefined

    const answered = handshake.readChallenge(bytes, this.dialled)
    if (answered === null) return undefined

    context.writeAndFlushSync(handshake.proof(this.dialled, answered))
    return this.sealed ? handshake.cipher(this.dialled, answered) : null
  }
}

/**
 * Sends messages, requests and players between shards over direct connections
 * @class
 */
export class ShardLink {
  /**
   * Topic a new shard takes a handed off player on
   */
  public static readonly claimTopic: string = 'netify:claim'

  /**
   * Topic a new shard confirms a player's arrival on
   */
  public static readonly settledTopic: string = 'netify:settled'

  /**
   * Topic a shard names its process on
   */
  public static readonly instanceTopic: string = 'netify:instance'

  /**
   * Milliseconds between tries at a shard that's restarting
   */
  private static readonly retryDelay: number = 50

  /**
   * Bytes kept free for the envelope around a handed off player
   */
  private static readonly envelopeSize: number = 512

  /**
   * This shard
   */
  public readonly id: number

  /**
   * Number of shards
   */
  public readonly count: number

  /**
   * Every shard's address
   */
  private readonly peers: readonly ShardPeer[]

  /**
   * Request timeout in milliseconds
   */
  private readonly timeout: number

  /**
   * Handoff timeout in milliseconds
   */
  private readonly handoffTimeout: number

  /**
   * Biggest message in bytes
   */
  private readonly maxMessageSize: number

  /**
   * Listeners by topic
   */
  private readonly listeners: Map<string, ShardListener>

  /**
   * Responders by topic
   */
  private readonly responders: Map<string, ShardResponder>

  /**
   * Requests waiting for replies by id
   */
  private readonly waiting: Map<number, Waiting>

  /**
   * Players sent away and not claimed yet, by token
   */
  private readonly departures: Map<string, Departure>

  /**
   * Outgoing connections by shard
   */
  private readonly connections: Map<number, Peer>

  /**
   * Connections with messages waiting to go out
   */
  private readonly dirty: Set<Peer>

  /**
   * Bound flush for the microtask
   */
  private readonly flusher: () => void

  /**
   * Where other shards connect, null for a lone shard
   */
  private server: ServerChannel | null

  /**
   * Names this process, new on every start
   */
  private readonly instance: string

  /**
   * Checks shard secrets, or null
   */
  private readonly handshake: LinkHandshake | null

  /**
   * Whether remote links may skip the secret
   */
  private readonly insecure: boolean

  /**
   * Running totals
   */
  private readonly tally: Tally

  /**
   * Last request id used
   */
  private nextId: number

  /**
   * Settles drain, or null
   */
  private idle: PromiseWithResolvers<undefined> | null

  /**
   * Set by close
   */
  private closed: boolean

  /**
   * Sets up a link, use open to start listening
   * @param options id, peers and timeouts
   */
  private constructor(options: ShardLinkOptions) {
    this.id = options.id ?? Cluster.workerId ?? 0
    this.peers = options.peers ?? ShardLink.localPeers()
    this.count = Math.max(1, this.peers.length)
    this.timeout = options.timeout ?? 5000
    this.handoffTimeout = options.handoffTimeout ?? 30000
    this.maxMessageSize = options.maxMessageSize ?? 16 * 1024 * 1024
    this.listeners = new Map<string, ShardListener>()
    this.responders = new Map<string, ShardResponder>()
    this.waiting = new Map<number, Waiting>()
    this.departures = new Map<string, Departure>()
    this.connections = new Map<number, Peer>()
    this.dirty = new Set<Peer>()
    this.server = null
    this.instance = crypto.randomUUID()
    this.handshake = ShardLink.handshakeFor(options)
    this.insecure = options.insecure ?? false
    this.tally = {
      sent: 0,
      received: 0,
      requests: 0,
      failures: 0,
      connects: 0,
      drops: 0,
      refused: 0,
      handoffs: 0,
      claimed: 0,
      recalled: 0,
      expired: 0,
    }
    this.nextId = 0
    this.idle = null
    this.closed = false
    this.flusher = (): void => {
      for (const peer of this.dirty) this.transmit(peer)
      this.dirty.clear()
    }

    this.responders.set(
      ShardLink.claimTopic,
      (claim: unknown, from: number): Uint8Array | null =>
        this.take(claim as Claim, from),
    )
    this.responders.set(ShardLink.instanceTopic, (): string => this.instance)
    this.listeners.set(
      ShardLink.settledTopic,
      (token: unknown, from: number): void => {
        this.settled(String(token), from)
      },
    )
  }

  /**
   * Starts listening for other shards
   * @param options id, peers and timeouts
   */
  public static async open(options: ShardLinkOptions = {}): Promise<ShardLink> {
    const link = new ShardLink(options)
    const reason = link.refusal()
    if (reason !== null) throw new RangeError(reason)

    await link.listen()
    return link
  }

  /**
   * Unix socket paths for every worker in this cluster, empty outside one
   */
  private static localPeers(): ShardPeer[] {
    const cluster = Cluster.clusterId
    const count = Cluster.workerCount
    if (cluster === null || count === null) return []

    return Array.from(
      { length: count },
      (_: unknown, index: number): ShardPeer => ({
        unix: join(tmpdir(), `netify-${cluster}-${String(index)}.sock`),
      }),
    )
  }

  /**
   * Listens on a topic, replacing any listener before it
   * @param topic the topic
   * @param listener gets the data and the sending shard
   */
  public on(topic: string, listener: ShardListener): this {
    this.listeners.set(topic, listener)
    return this
  }

  /**
   * Counts since the link opened
   */
  public get stats(): ShardLinkStats {
    return { ...this.tally, departing: this.departures.size }
  }

  /**
   * False after close
   */
  public get isOpen(): boolean {
    return !this.closed
  }

  /**
   * Whether a topic has a listener
   * @param topic name to look up
   */
  public listens(topic: string): boolean {
    return this.listeners.has(topic)
  }

  /**
   * Stops listening on a topic
   * @param topic the topic
   */
  public off(topic: string): this {
    this.listeners.delete(topic)
    return this
  }

  /**
   * Answers requests on a topic, replacing any responder before it
   * @param topic the topic
   * @param responder returns the reply or a promise of it
   */
  public handle(topic: string, responder: ShardResponder): this {
    this.responders.set(topic, responder)
    return this
  }

  /**
   * Sends a message to one shard
   * @param shard the target
   * @param topic the topic
   * @param data anything structured clone can copy
   */
  public send(shard: number, topic: string, data: unknown): void {
    this.check(shard)

    this.post({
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
   * Sends a message to every other shard
   * @param topic the topic
   * @param data anything structured clone can copy
   */
  public broadcast(topic: string, data: unknown): void {
    if (this.closed) throw new Error('Link is closed')

    for (let shard = 0; shard < this.count; shard++) {
      if (shard === this.id) continue
      this.post({
        kind: 'send',
        from: this.id,
        to: shard,
        topic,
        id: 0,
        data,
        error: null,
      })
    }
  }

  /**
   * Asks one shard something and waits for its reply
   * @param shard the target
   * @param topic the topic
   * @param data anything structured clone can copy
   */
  public request<T>(shard: number, topic: string, data: unknown): Promise<T> {
    this.check(shard)

    const id = ++this.nextId
    this.tally.requests += 1
    const resolvers = Promise.withResolvers<unknown>()
    const timer = setTimeout((): void => {
      this.settle(id, null, 'Request timed out')
    }, this.timeout)
    timer.unref()
    this.waiting.set(id, { resolvers, shard, timer })

    this.post({
      kind: 'request',
      from: this.id,
      to: shard,
      topic,
      id,
      data,
      error: null,
    })
    return resolvers.promise as Promise<T>
  }

  /**
   * Keeps a player's state for another shard to claim and returns their token
   * @param shard the new shard
   * @param state anything structured clone can copy
   */
  public handoff(shard: number, state: unknown): string {
    this.check(shard)

    const bytes = this.pack(state)
    const token = `${String(this.id)}.${crypto.randomUUID()}`
    const timer = setTimeout((): void => {
      this.tally.expired += 1
      this.forget(token)
    }, this.handoffTimeout)
    timer.unref()

    this.tally.handoffs += 1
    this.departures.set(token, { bytes, shard, taker: null, timer })
    return token
  }

  /**
   * Takes a handed off player from their old shard, or null
   * @param token from handoff
   */
  public async claim<T>(token: string): Promise<T | null> {
    const from = Number.parseInt(token, 10)
    if (!Number.isInteger(from) || from < 0 || from >= this.count) return null

    const claim: Claim = { token, instance: this.instance }
    const bytes = await this.request<Uint8Array | null>(
      from,
      ShardLink.claimTopic,
      claim,
    )
    if (bytes === null) return null

    if (!this.closed) this.send(from, ShardLink.settledTopic, token)
    return deserialize(bytes) as T
  }

  /**
   * Takes back a player who never arrived, or null
   * @param token from handoff
   */
  public async recall<T>(token: string): Promise<T | null> {
    const departure = this.departures.get(token)
    if (departure === undefined) return null

    if (departure.taker !== null) {
      const gone = await this.replaced(departure.shard, departure.taker)
      if (!gone || this.departures.get(token) !== departure) return null
    }

    this.forget(token)
    this.tally.recalled += 1
    return deserialize(departure.bytes) as T
  }

  /**
   * Waits for every handoff to leave
   */
  public drain(): Promise<void> {
    if (this.departures.size === 0) return Promise.resolve()

    this.idle ??= Promise.withResolvers<undefined>()
    return this.idle.promise
  }

  /**
   * Handles a message that came in from another shard
   * @param message what was decoded
   */
  public deliver(message: ShardMessage): void {
    if (this.closed) return
    this.tally.received += 1

    switch (message.kind) {
      case 'send':
        this.listeners.get(message.topic)?.(message.data, message.from)
        return
      case 'request':
        void this.answer(message)
        return
      case 'reply':
        this.settle(message.id, message.data, message.error)
    }
  }

  /**
   * Stops listening, drops connections and fails every waiting request
   */
  public async close(): Promise<void> {
    if (this.closed) return
    this.closed = true

    for (const id of [...this.waiting.keys()]) {
      this.settle(id, null, 'Link is closed')
    }

    for (const token of [...this.departures.keys()]) this.forget(token)

    const channels = [...this.connections.values()]
      .map((peer: Peer): Channel | null => peer.channel)
      .filter((channel: Channel | null): channel is Channel => channel !== null)
    this.connections.clear()
    await Promise.allSettled(
      channels.map((channel: Channel): Promise<void> => channel.close()),
    )
    await this.server?.close()
    this.removeSocket()
  }

  /**
   * Checks the id, peers and message size
   */
  private refusal(): string | null {
    if (!Number.isInteger(this.id) || this.id < 0) return 'Shard is invalid'
    if (this.peers.length > 0 && this.id >= this.peers.length) {
      return 'Shard is invalid'
    }

    if (!Number.isInteger(this.maxMessageSize) || this.maxMessageSize < 1) {
      return 'Message size is invalid'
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
    return this.peers.some((peer: ShardPeer): boolean => {
      if (!('hostname' in peer)) return false

      const host = peer.hostname
      return host !== 'localhost' && host !== '::1' && !host.startsWith('127.')
    })
  }

  /**
   * Wire bytes for one frame
   * @param peer the connection record
   * @param bytes the frame
   */
  private static sealFor(peer: Peer, bytes: Uint8Array): Uint8Array {
    return peer.cipher === null ? bytes : peer.cipher.seal(bytes)
  }

  /**
   * The handshake for a link's secret, or null
   * @param options link settings
   */
  private static handshakeFor(options: ShardLinkOptions): LinkHandshake | null {
    const secret =
      options.secret ?? (options.peers === undefined ? Cluster.secret : null)
    if (secret === null) return null
    if (secret.length === 0) throw new RangeError('Secret is empty')

    return new LinkHandshake(secret)
  }

  /**
   * Binds this shard's address, nothing for a lone shard
   */
  private async listen(): Promise<void> {
    const own = this.peers[this.id]
    if (own === undefined) return

    this.removeSocket()
    this.server = await new ServerBootstrap()
      .childHandler((channel: Channel): void => {
        this.frame(channel)
        channel.pipeline.addLast<ShardReceiver>(
          'shard',
          new ShardReceiver(
            this,
            this.handshake,
            this.timeout,
            this.sealedTo(this.id),
            (): void => {
              this.tally.refused += 1
            },
          ),
        )
      })
      .bind(own)
  }

  /**
   * Deletes a stale Unix socket file
   */
  private removeSocket(): void {
    const own = this.peers[this.id]
    if (own !== undefined && 'unix' in own) rmSync(own.unix, { force: true })
  }

  /**
   * Adds the length framing to a pipeline
   * @param channel the channel
   */
  private frame(channel: Channel): void {
    channel.pipeline
      .addLast<LengthFieldBasedFrameDecoder>(
        'frames',
        new LengthFieldBasedFrameDecoder({
          maxFrameLength: this.maxMessageSize + 4 + LinkCipher.overhead,
          lengthFieldLength: 4,
          initialBytesToStrip: 4,
        }),
      )
      .addLast<LengthFieldPrepender>(
        'length',
        new LengthFieldPrepender({ lengthFieldLength: 4 }),
      )
  }

  /**
   * Throws for a shard outside the link
   * @param shard the target
   */
  private check(shard: number): void {
    if (this.closed) throw new Error('Link is closed')
    if (!Number.isInteger(shard) || shard < 0 || shard >= this.count) {
      throw new RangeError('Shard is invalid')
    }
  }

  /**
   * Delivers a message locally or sends it to its shard
   * @param message the message
   */
  private post(message: ShardMessage): void {
    if (message.to === this.id) {
      queueMicrotask((): void => {
        this.deliver(message)
      })
      return
    }

    const peer = this.connect(message.to)
    this.tally.sent += 1
    peer.queue.push(message)
    if (peer.channel === null) return

    if (this.dirty.size === 0) queueMicrotask(this.flusher)
    this.dirty.add(peer)
  }

  /**
   * Sends everything queued for a connection as one frame
   * @param peer the connection
   */
  private transmit(peer: Peer): void {
    const channel = peer.channel
    const queue = peer.queue
    if (channel === null || queue.length === 0) return

    peer.queue = []
    const bytes = serialize(queue, { binaryType: 'nodebuffer' })
    if (bytes.length <= this.maxMessageSize) {
      channel.writeAndFlushSync(ShardLink.sealFor(peer, bytes))
      return
    }

    for (const message of queue) {
      const single = serialize([message], { binaryType: 'nodebuffer' })
      if (single.length <= this.maxMessageSize) {
        channel.writeSync(ShardLink.sealFor(peer, single))
      } else if (message.kind === 'request') {
        this.settle(message.id, null, 'Message is too large')
      }
    }

    void channel.flush()
  }

  /**
   * The connection to a shard, started if there isn't one
   * @param shard the shard
   */
  private connect(shard: number): Peer {
    const existing = this.connections.get(shard)
    if (existing !== undefined) return existing

    const peer: Peer = { channel: null, queue: [], cipher: null }
    this.connections.set(shard, peer)

    const address = this.peers[shard]
    if (address === undefined) {
      queueMicrotask((): void => {
        this.lose(shard, peer)
      })
      return peer
    }

    new Bootstrap()
      .handler((channel: Channel): void => {
        this.frame(channel)
      })
      .connect(address)
      .then(
        (channel: Channel): void => {
          this.opened(shard, peer, channel)
        },
        (): void => {
          this.lose(shard, peer)
        },
      )
    return peer
  }

  /**
   * Sets up a new outgoing connection
   * @param shard the shard
   * @param peer the connection record
   * @param channel the new channel
   */
  private opened(shard: number, peer: Peer, channel: Channel): void {
    if (this.closed || this.connections.get(shard) !== peer) {
      void channel.close()
      return
    }

    void channel.closed.then((): void => {
      if (this.connections.get(shard) === peer) this.lose(shard, peer)
    })
    const timer = setTimeout((): void => {
      void channel.close()
    }, this.timeout)
    timer.unref()

    const dialler = new ShardDialler(
      this.handshake,
      this.sealedTo(shard),
      (cipher: LinkCipher | null): void => {
        clearTimeout(timer)
        this.trust(peer, channel, cipher)
      },
      (reason: string): void => {
        clearTimeout(timer)
        this.lose(shard, peer, reason)
        void channel.close()
      },
    )
    channel.pipeline.addLast<ShardDialler>('handshake', dialler)
    channel.writeAndFlushSync(dialler.hello)
  }

  /**
   * Whether frames to a shard get sealed
   * @param shard the shard
   */
  private sealedTo(shard: number): boolean {
    const address = this.peers[shard]

    return (
      this.handshake !== null && address !== undefined && 'hostname' in address
    )
  }

  /**
   * Flushes the backlog to a ready connection
   * @param peer the connection record
   * @param channel its channel
   * @param cipher seals frames to that shard, or null
   */
  private trust(peer: Peer, channel: Channel, cipher: LinkCipher | null): void {
    if (!channel.isActive) return

    this.tally.connects += 1
    peer.cipher = cipher
    peer.channel = channel
    this.transmit(peer)
  }

  /**
   * Forgets a connection that failed and fails requests waiting on it
   * @param shard the shard
   * @param peer the failed connection
   * @param reason what waiting requests are told
   */
  private lose(shard: number, peer: Peer, reason = 'Shard is down'): void {
    if (this.connections.get(shard) === peer) this.connections.delete(shard)
    if (peer.channel !== null) this.tally.drops += 1
    peer.queue = []

    for (const [id, waiting] of this.waiting) {
      if (waiting.shard === shard) this.settle(id, null, reason)
    }
  }

  /**
   * Runs the responder for a request and sends the reply back
   * @param request the request
   */
  private async answer(request: ShardMessage): Promise<void> {
    const responder = this.responders.get(request.topic)
    if (responder === undefined) {
      this.reply(request, null, 'Topic has no handler')
      return
    }

    try {
      const data: unknown = await responder(request.data, request.from)
      this.reply(request, data, null)
    } catch (cause) {
      this.reply(
        request,
        null,
        cause instanceof Error ? cause.message : 'Request failed',
      )
    }
  }

  /**
   * Sends a reply unless the link closed meanwhile
   * @param request what it answers
   * @param data the reply
   * @param error why it failed, or null
   */
  private reply(
    request: ShardMessage,
    data: unknown,
    error: string | null,
  ): void {
    if (this.closed) return

    this.post({
      kind: 'reply',
      from: this.id,
      to: request.from,
      topic: request.topic,
      id: request.id,
      data,
      error,
    })
  }

  /**
   * Resolves or rejects a waiting request
   * @param id the request id
   * @param data the reply
   * @param error why it failed, or null
   */
  private settle(id: number, data: unknown, error: string | null): void {
    const waiting = this.waiting.get(id)
    if (waiting === undefined) return

    clearTimeout(waiting.timer)
    this.waiting.delete(id)
    if (error === null) {
      waiting.resolvers.resolve(data)
      return
    }

    this.tally.failures += 1
    waiting.resolvers.reject(new Error(error))
  }

  /**
   * Copies a player's state into bytes
   * @param state anything structured clone can copy
   */
  private pack(state: unknown): Uint8Array {
    let bytes: Uint8Array
    try {
      bytes = serialize(state, { binaryType: 'nodebuffer' })
    } catch (cause) {
      throw new Error('State is invalid', { cause })
    }

    if (bytes.length > this.maxMessageSize - ShardLink.envelopeSize) {
      throw new RangeError('State is too large')
    }

    return bytes
  }

  /**
   * Lends a player to the shard they were sent to, or null
   * @param claim the token and who's asking
   * @param from the shard asking
   */
  private take(claim: Claim, from: number): Uint8Array | null {
    const departure = this.departures.get(claim.token)
    if (departure?.shard !== from || departure.taker !== null) return null

    departure.taker = claim.instance
    return departure.bytes
  }

  /**
   * Lets go of a player their new shard confirmed
   * @param token from handoff
   * @param from the shard confirming
   */
  private settled(token: string, from: number): void {
    const departure = this.departures.get(token)
    if (departure?.shard !== from || departure.taker === null) return

    this.tally.claimed += 1
    this.forget(token)
  }

  /**
   * True if a different process answers for a shard
   * @param shard the shard
   * @param instance the process that was there
   */
  private async replaced(shard: number, instance: string): Promise<boolean> {
    const deadline = performance.now() + this.timeout

    for (;;) {
      try {
        const current = await this.request<string>(
          shard,
          ShardLink.instanceTopic,
          null,
        )
        return current !== instance
      } catch (error) {
        const down = error instanceof Error && error.message === 'Shard is down'
        if (!down || performance.now() >= deadline) throw error
      }

      await Bun.sleep(ShardLink.retryDelay)
    }
  }

  /**
   * Drops a departure and settles drain after the last one
   * @param token from handoff
   */
  private forget(token: string): void {
    const departure = this.departures.get(token)
    if (departure === undefined) return

    clearTimeout(departure.timer)
    this.departures.delete(token)
    if (this.departures.size > 0) return

    this.idle?.resolve(undefined)
    this.idle = null
  }
}
