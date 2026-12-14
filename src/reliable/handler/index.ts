import { DuplexHandlerAdapter } from '../../channel/handler/duplex/index.ts'
import type { HandlerContext } from '../../channel/context/index.ts'
import type { Outcome } from '../../channel/handler/index.ts'
import { DatagramChannel } from '../../datagram/channel/index.ts'
import {
  DatagramPacket,
  type PacketAddress,
} from '../../datagram/packet/index.ts'
import type { RuntimeTimeout } from '../../runtime/types/index.ts'
import { type KeyPair, PacketCipher } from '../cipher/index.ts'
import { CookieJar } from '../cookie/index.ts'
import {
  acceptPacket,
  connectPacket,
  disconnectPacket,
  isOurs,
  keySalt,
  readUint32,
  refusalMessage,
  refusePacket,
  writeUint32,
} from '../handshake/index.ts'
import type { LaneOptions } from '../lane/index.ts'
import {
  type DisconnectReason,
  PeerConnected,
  PeerDisconnected,
  ReliableMessage,
} from '../message/index.ts'
import {
  ConnectField,
  PacketKind,
  RefuseReason,
  acceptSize,
  acceptTerms,
  challengeSize,
  connectSize,
  cookieSize,
  dataHeaderSize,
  encryptFlag,
  keySize,
  messageHeaderSize,
  protocolMagic,
  protocolVersion,
  refuseSize,
} from '../packet/index.ts'
import { Receipt, ReliablePeer } from '../peer/index.ts'
import { PeerRegistry } from '../registry/index.ts'
import { Terms } from '../terms/index.ts'

/**
 * Which end of the handshake this is
 */
export type ReliableRole = 'server' | 'client'

/**
 * Fake network trouble for tests
 */
export type SimulateOptions = {
  /**
   * Share of packets dropped, 0 to 1
   */
  readonly loss?: number

  /**
   * Delay added to every packet in ms
   */
  readonly latency?: number

  /**
   * Most random delay in ms
   */
  readonly jitter?: number

  /**
   * Share of packets sent twice, 0 to 1
   */
  readonly duplicate?: number
}

/**
 * Keys for an encrypted session
 */
export type EncryptionOptions = {
  /**
   * The server's fixed keys, or a fresh pair
   */
  readonly keyPair?: KeyPair

  /**
   * The key a client expects the server to have, stops anyone sitting in the middle
   */
  readonly serverPublicKey?: Uint8Array
}

/**
 * Settings for ReliableHandler
 */
export type ReliableOptions = {
  /**
   * Server waits for peers, client connects to one
   */
  readonly role: ReliableRole

  /**
   * Where the client connects to, clients only
   */
  readonly server?: PacketAddress

  /**
   * Lane settings, the same on both ends, reliable ordered then unreliable by default
   */
  readonly lanes?: readonly LaneOptions[]

  /**
   * Biggest packet sent
   */
  readonly mtu?: number

  /**
   * Drop a peer after this many ms of silence, 10 seconds by default
   */
  readonly timeout?: number

  /**
   * Send an empty packet after this many ms without sending, 1 second by default
   */
  readonly keepalive?: number

  /**
   * How often resends, acks and timeouts are checked, 10 ms by default
   */
  readonly tick?: number

  /**
   * Longest a lone ack waits for company in ms, 1 by default
   */
  readonly ackDelay?: number

  /**
   * Peers allowed at once, 4096 by default
   */
  readonly maxPeers?: number

  /**
   * Peers allowed from one host, or one /64 for IPv6, 64 by default
   */
  readonly maxPeersPerAddress?: number

  /**
   * Biggest message after joining fragments, 256 KiB by default
   */
  readonly maxMessageSize?: number

  /**
   * Bytes queued per lane before send throws, each message counting 64 more, 4 MiB by default
   */
  readonly maxQueuedBytes?: number

  /**
   * Sends of one message before giving up on the peer, 64 by default
   */
  readonly maxResends?: number

  /**
   * Reliable messages in flight per lane, 1024 by default
   */
  readonly window?: number

  /**
   * Halve the window on loss and grow it back on acks, off by default
   */
  readonly congestion?: boolean

  /**
   * Bytes per second sent to each peer, no limit by default
   */
  readonly maxSendRate?: number

  /**
   * Paces new sends to the path's delivery rate
   */
  readonly pacing?: boolean

  /**
   * Encrypt data packets, both ends have to agree, off by default
   */
  readonly encryption?: boolean | EncryptionOptions

  /**
   * Fake loss and lag, off by default
   */
  readonly simulate?: SimulateOptions

  /**
   * Early admission filter checked on new remote addresses before issuing cookies
   */
  readonly admit?: (address: string) => boolean

  /**
   * Inbound data packets per second allowed per peer, 0 for unlimited
   */
  readonly maxPacketsPerSecond?: number

  /**
   * Outbound stateless challenge packets per second across all peers, 0 for unlimited
   */
  readonly maxChallengesPerSecond?: number
}

/**
 * Running totals for one handler
 */
export type HandlerSnapshot = {
  /**
   * Peers connected right now
   */
  readonly peers: number

  /**
   * Connects turned away
   */
  readonly handshakesRefused: number

  /**
   * Malformed packets dropped
   */
  readonly malformed: number

  /**
   * Replayed sealed packets dropped
   */
  readonly replayed: number

  /**
   * Duplicates and strays dropped
   */
  readonly stale: number
}

/**
 * Encryption settings with keys filled in
 */
type Encryption = {
  /**
   * Our keys
   */
  readonly keyPair: KeyPair

  /**
   * Expected server key, or null
   */
  readonly serverPublicKey: Uint8Array | null
}

/**
 * Settings with every default filled in
 */
type Settings = {
  /**
   * Same as ReliableOptions.role
   */
  readonly role: ReliableRole

  /**
   * Same as ReliableOptions.server, or null
   */
  readonly server: PacketAddress | null

  /**
   * Same as ReliableOptions.lanes
   */
  readonly lanes: readonly LaneOptions[]

  /**
   * Same as ReliableOptions.mtu
   */
  readonly mtu: number

  /**
   * Same as ReliableOptions.timeout
   */
  readonly timeout: number

  /**
   * Same as ReliableOptions.keepalive
   */
  readonly keepalive: number

  /**
   * Same as ReliableOptions.tick
   */
  readonly tick: number

  /**
   * Same as ReliableOptions.ackDelay
   */
  readonly ackDelay: number

  /**
   * Same as ReliableOptions.maxPeers
   */
  readonly maxPeers: number

  /**
   * Same as ReliableOptions.maxPeersPerAddress
   */
  readonly maxPeersPerAddress: number

  /**
   * Same as ReliableOptions.maxMessageSize
   */
  readonly maxMessageSize: number

  /**
   * Same as ReliableOptions.maxQueuedBytes
   */
  readonly maxQueuedBytes: number

  /**
   * Same as ReliableOptions.maxResends
   */
  readonly maxResends: number

  /**
   * Same as ReliableOptions.window
   */
  readonly window: number

  /**
   * Same as ReliableOptions.congestion
   */
  readonly congestion: boolean

  /**
   * Same as ReliableOptions.maxSendRate, 0 for none
   */
  readonly maxSendRate: number

  /**
   * Same as ReliableOptions.pacing
   */
  readonly pacing: boolean

  /**
   * Same as ReliableOptions.encryption, or null
   */
  readonly encryption: Encryption | null

  /**
   * Same as ReliableOptions.simulate, or null
   */
  readonly simulate: Required<SimulateOptions> | null

  /**
   * Same as ReliableOptions.admit, or null
   */
  readonly admit: ((address: string) => boolean) | null

  /**
   * Same as ReliableOptions.maxPacketsPerSecond, 0 for unlimited
   */
  readonly maxPacketsPerSecond: number

  /**
   * Same as ReliableOptions.maxChallengesPerSecond, 0 for unlimited
   */
  readonly maxChallengesPerSecond: number
}

/**
 * Reliable UDP on a DatagramChannel, turns packets into ReliableMessages and back
 * @class
 */
export class ReliableHandler extends DuplexHandlerAdapter {
  /**
   * Reliable ordered on lane 0, unreliable on lane 1
   */
  public static readonly defaultLanes: readonly LaneOptions[] = [
    { delivery: 'reliable-ordered' },
    { delivery: 'unreliable' },
  ]

  /**
   * How often a client repeats its connect packet
   */
  public static readonly connectInterval = 100

  /**
   * Milliseconds before a new salt from a peer's address can replace it
   */
  public static readonly resaltAfter: number = 1000

  /**
   * Cookies a host may spend per stretch for each peer it's allowed
   */
  private static readonly spendsPerPeer: number = 32

  /**
   * Milliseconds each slot of resting peers covers
   */
  private static readonly restStep: number = 50

  /**
   * Unsent bytes on the socket past which peers hold their packets back
   */
  private static readonly backlogLimit: number = 256 * 1024

  /**
   * Reusable 29-byte challenge packet views kept per server handler
   */
  private static readonly challengePoolSize: number = 256

  /**
   * Settings with defaults filled in
   */
  private readonly settings: Settings

  /**
   * Limits offered in the handshake
   */
  private readonly terms: Terms

  /**
   * Connects turned away so far
   */
  private handshakesRefused: number

  /**
   * Malformed packets so far
   */
  private malformed: number

  /**
   * Replays dropped so far
   */
  private replayed: number

  /**
   * Duplicates and strays so far
   */
  private stale: number

  /**
   * Peers by address
   */
  private readonly registry: PeerRegistry

  /**
   * Peers with something new to send
   */
  private dirty: Set<ReliablePeer>

  /**
   * Spare set swapped with dirty during flushDirty
   */
  private flushing: Set<ReliablePeer>

  /**
   * Peers owed a lone ack
   */
  private readonly acking: Set<ReliablePeer>

  /**
   * Finished packets waiting to be written
   */
  private readonly outbox: Uint8Array[]

  /**
   * Messages one data packet let out, emptied after each one
   */
  private readonly arrivals: ReliableMessage[]

  /**
   * Hands out and checks connect cookies
   */
  private readonly cookies: CookieJar

  /**
   * Remaining outbound challenge tokens
   */
  private challengeTokens: number

  /**
   * Last timestamp the challenge token bucket refilled
   */
  private challengeRefilledAt: number

  /**
   * Reusable 29-byte views for challenge replies, or null
   */
  private challengeViews: readonly Uint8Array[] | null

  /**
   * Challenge views handed out since the outbound queue last emptied
   */
  private challengeUsed: number

  /**
   * Whether queued challenge replies are waiting for channelReadComplete
   */
  private challengePending: boolean

  /**
   * Pipeline slot, or null
   */
  private context: HandlerContext | null

  /**
   * Cached datagram channel for raw writes, or null
   */
  private datagram: DatagramChannel | null

  /**
   * Cached burst timestamp during inbound reads, or -1
   */
  private burstNow: number

  /**
   * Reused peer list collected for disconnection during update
   */
  private readonly gone: ReliablePeer[]

  /**
   * Reused disconnect reasons lined up with gone
   */
  private readonly goneReasons: DisconnectReason[]

  /**
   * Tick timer, or null
   */
  private timer: RuntimeTimeout | null

  /**
   * Delayed ack timer, or null
   */
  private ackTimer: RuntimeTimeout | null

  /**
   * Whether a flush is already on its way
   */
  private scheduled: boolean

  /**
   * Peers every tick looks at
   */
  private readonly awake: Set<ReliablePeer>

  /**
   * Quiet peers by the slot they wake in
   */
  private readonly resting: Map<number, Set<ReliablePeer>>

  /**
   * Last slot whose peers were woken
   */
  private wokenTo: number

  /**
   * Whether the socket still holds too much from earlier sends
   */
  private backed: boolean

  /**
   * The client's peer for the server, or null
   */
  private server: ReliablePeer | null

  /**
   * Cookie from the server, or null
   */
  private cookie: Uint8Array | null

  /**
   * When that cookie was issued
   */
  private cookieTime: number

  /**
   * When the client started connecting
   */
  private connectStartedAt: number

  /**
   * When the client last sent a connect packet
   */
  private lastConnectAt: number

  /**
   * Settles on connect or give up
   */
  private readonly connecting: PromiseWithResolvers<ReliablePeer>

  /**
   * Bound copy for peers
   */
  private readonly wake: (peer: ReliablePeer) => void

  /**
   * Runs the microtask flush for dirty peers
   */
  private readonly flushTask: () => void

  /**
   * Runs the delayed ack timer callback
   */
  private readonly ackFlushTask: () => void

  /**
   * Checks the settings and fills in defaults
   * @param options role, lanes and limits
   */
  public constructor(options: ReliableOptions) {
    super()

    const settings = ReliableHandler.resolve(options)
    const reason = ReliableHandler.refusal(settings)
    if (reason !== null) throw new RangeError(reason)

    this.settings = settings
    this.terms = Terms.of(
      settings.lanes,
      settings.window,
      settings.mtu,
      settings.maxMessageSize,
    )
    this.handshakesRefused = 0
    this.malformed = 0
    this.replayed = 0
    this.stale = 0
    this.registry = new PeerRegistry()
    this.dirty = new Set<ReliablePeer>()
    this.flushing = new Set<ReliablePeer>()
    this.awake = new Set<ReliablePeer>()
    this.resting = new Map<number, Set<ReliablePeer>>()
    this.wokenTo = 0
    this.backed = false
    this.acking = new Set<ReliablePeer>()
    this.outbox = []
    this.arrivals = []
    this.cookies = new CookieJar(
      Math.min(
        CookieJar.capacity,
        settings.maxPeersPerAddress * ReliableHandler.spendsPerPeer,
      ),
    )
    this.challengeTokens = settings.maxChallengesPerSecond
    this.challengeRefilledAt = performance.now()
    this.challengeViews = null
    this.challengeUsed = 0
    this.challengePending = false
    this.context = null
    this.datagram = null
    this.burstNow = -1
    this.gone = []
    this.goneReasons = []
    this.timer = null
    this.ackTimer = null
    this.scheduled = false
    this.server = null
    this.cookie = null
    this.cookieTime = 0
    this.connectStartedAt = 0
    this.lastConnectAt = 0
    this.connecting = Promise.withResolvers<ReliablePeer>()
    void this.connecting.promise.catch((): undefined => undefined)
    this.wake = (peer: ReliablePeer): void => {
      this.schedule(peer)
    }
    this.flushTask = (): void => {
      const context = this.context
      if (context !== null) this.flushDirty(context)
    }
    this.ackFlushTask = (): void => {
      this.ackTimer = null
      const context = this.context
      if (context !== null) this.flushAcks(context)
    }
  }

  /**
   * Makes keys for a server with a fixed identity
   */
  public static generateKeyPair(): KeyPair {
    return PacketCipher.generateKeyPair()
  }

  /**
   * Resolves with the server's peer
   */
  public get connected(): Promise<ReliablePeer> {
    return this.connecting.promise
  }

  /**
   * Every known peer
   */
  public get peers(): ReadonlySet<ReliablePeer> {
    return this.registry.peers
  }

  /**
   * Totals so far
   */
  public snapshot(): HandlerSnapshot {
    const snapshot: HandlerSnapshot = {
      peers: this.registry.size,
      handshakesRefused: this.handshakesRefused,
      malformed: this.malformed,
      replayed: this.replayed,
      stale: this.stale,
    }

    return snapshot
  }

  /**
   * Public key, or null
   */
  public get publicKey(): Uint8Array | null {
    return this.settings.encryption?.keyPair.publicKey ?? null
  }

  /**
   * Fills in a default for everything left out
   * @param options handler settings
   */
  private static resolve(options: ReliableOptions): Settings {
    const simulate = options.simulate

    return {
      role: options.role,
      server: options.server ?? null,
      lanes: options.lanes ?? ReliableHandler.defaultLanes,
      mtu: options.mtu ?? 1200,
      timeout: options.timeout ?? 10_000,
      keepalive: options.keepalive ?? 1000,
      tick: options.tick ?? 10,
      ackDelay: options.ackDelay ?? 1,
      maxPeers: options.maxPeers ?? 4096,
      maxPeersPerAddress: options.maxPeersPerAddress ?? 64,
      maxMessageSize: options.maxMessageSize ?? 256 * 1024,
      maxQueuedBytes: options.maxQueuedBytes ?? 4 * 1024 * 1024,
      maxResends: options.maxResends ?? 64,
      window: options.window ?? 1024,
      congestion: options.congestion ?? false,
      maxSendRate: options.maxSendRate ?? 0,
      pacing: options.pacing ?? true,
      encryption: ReliableHandler.resolveEncryption(options.encryption),
      simulate:
        simulate === undefined
          ? null
          : {
              loss: simulate.loss ?? 0,
              latency: simulate.latency ?? 0,
              jitter: simulate.jitter ?? 0,
              duplicate: simulate.duplicate ?? 0,
            },
      admit: options.admit ?? null,
      maxPacketsPerSecond: options.maxPacketsPerSecond ?? 0,
      maxChallengesPerSecond: options.maxChallengesPerSecond ?? 0,
    }
  }

  /**
   * Keys for encryption, or null
   * @param encryption encryption settings
   */
  private static resolveEncryption(
    encryption: boolean | EncryptionOptions | undefined,
  ): Encryption | null {
    if (encryption === undefined || encryption === false) return null
    if (encryption === true) {
      return { keyPair: PacketCipher.generateKeyPair(), serverPublicKey: null }
    }

    return {
      keyPair: encryption.keyPair ?? PacketCipher.generateKeyPair(),
      serverPublicKey: encryption.serverPublicKey ?? null,
    }
  }

  /**
   * Why the settings won't work, or null
   * @param settings settings with defaults filled in
   */
  private static refusal(settings: Settings): string | null {
    if (settings.role === 'client' && settings.server === null) {
      return 'Server is not set'
    }

    if (settings.mtu < 256 || settings.mtu > 65_507)
      return 'MTU is out of range'
    if (settings.lanes.length < 1 || settings.lanes.length > 127) {
      return 'Lane count is out of range'
    }

    if (settings.window < 1 || settings.window > 16_384) {
      return 'Window is out of range'
    }

    const payload =
      ReliableHandler.peerMtu(settings) - dataHeaderSize - messageHeaderSize
    const fragments = Math.ceil(settings.maxMessageSize / payload)
    if (fragments > 255 || fragments > settings.window) {
      return 'Message size needs too many fragments'
    }

    if (settings.tick <= 0 || settings.timeout <= 0 || settings.ackDelay < 0) {
      return 'Timer is out of range'
    }

    if (settings.maxSendRate < 0) return 'Send rate is negative'
    if (
      !Number.isFinite(settings.maxPacketsPerSecond) ||
      settings.maxPacketsPerSecond < 0
    ) {
      return 'Packet rate is invalid'
    }

    if (
      !Number.isFinite(settings.maxChallengesPerSecond) ||
      settings.maxChallengesPerSecond < 0
    ) {
      return 'Challenge rate is invalid'
    }

    for (const lane of settings.lanes) {
      if (
        lane.maxQueuedBytes !== undefined &&
        (!Number.isFinite(lane.maxQueuedBytes) || lane.maxQueuedBytes <= 0)
      ) {
        return 'Lane queue limit is invalid'
      }

      if (
        lane.maxResends !== undefined &&
        (!Number.isInteger(lane.maxResends) || lane.maxResends <= 0)
      ) {
        return 'Lane resend limit is invalid'
      }

      if (lane.priority !== undefined && !Number.isFinite(lane.priority)) {
        return 'Lane priority is invalid'
      }
    }

    if (settings.maxPeersPerAddress < 1) return 'Peers per address is too low'
    return null
  }

  /**
   * Packet size peers build to, leaving room for the cipher
   * @param settings settings with defaults filled in
   */
  private static peerMtu(settings: Settings): number {
    return settings.encryption === null
      ? settings.mtu
      : settings.mtu - PacketCipher.overhead
  }

  /**
   * Starts ticking if the channel is already up
   * @param context pipeline slot to reply from
   */
  public handlerAdded(context: HandlerContext): void {
    this.context = context
    this.datagram =
      context.channel instanceof DatagramChannel ? context.channel : null
    if (context.channel.isActive) this.start(context)
  }

  /**
   * Stops ticking and says goodbye to every peer
   * @param context pipeline slot being removed
   */
  public handlerRemoved(context: HandlerContext): void {
    this.datagram = null
    this.stop(context)
  }

  /**
   * Starts ticking and, on a client, connecting
   * @param context pipeline slot to reply from
   */
  public override channelActive(context: HandlerContext): Outcome {
    this.context = context
    this.datagram =
      context.channel instanceof DatagramChannel ? context.channel : null
    this.start(context)
    context.fireChannelActive()
  }

  /**
   * Stops ticking and forgets every peer
   * @param context pipeline slot to reply from
   */
  public override channelInactive(context: HandlerContext): Outcome {
    this.stop(context)
    context.fireChannelInactive()
  }

  /**
   * Clears the cached burst timestamp and flushes queued challenges
   * @param context pipeline slot to reply from
   */
  public override channelReadComplete(context: HandlerContext): Outcome {
    this.burstNow = -1
    if (this.challengePending) {
      this.challengePending = false
      context.flush()
    }

    context.fireChannelReadComplete()
  }

  /**
   * Sorts incoming packets by kind
   * @param context pipeline slot to reply from
   * @param message usually a DatagramPacket
   */
  public override channelRead(
    context: HandlerContext,
    message: unknown,
  ): Outcome {
    if (!(message instanceof DatagramPacket) || message.sender === null) {
      context.fireChannelRead(message)
      return
    }

    if (
      this.server !== null &&
      (message.sender.port !== this.server.address.port ||
        message.sender.hostname !== this.server.address.hostname)
    ) {
      return
    }

    const bytes = message.content.toUint8Array()
    let now = this.burstNow
    if (now < 0) {
      now = performance.now()
      this.burstNow = now
    }

    switch ((bytes[0] ?? 0) & 0x7f) {
      case PacketKind.data:
        this.data(context, bytes, message.sender, now)
        return
      case PacketKind.connect:
        this.connect(context, bytes, message.sender, now)
        return
      case PacketKind.challenge:
        this.challenge(context, bytes, now)
        return
      case PacketKind.accept:
        this.accept(context, bytes, now)
        return
      case PacketKind.disconnect:
        this.hangup(context, bytes, message.sender, now)
        return
      case PacketKind.refuse:
        this.refused(bytes)
        return
    }

    this.malformed += 1
  }

  /**
   * Sends ReliableMessages through their peer and passes anything else on
   * @param context pipeline slot to reply from
   * @param message usually a ReliableMessage
   */
  public override write(context: HandlerContext, message: unknown): void {
    if (!(message instanceof ReliableMessage)) {
      context.write(message)
      return
    }

    try {
      message.peer.send(message.lane, message.content)
    } catch (cause) {
      throw new Error('Send failed', { cause })
    }
  }

  /**
   * Says goodbye to every peer before the channel closes
   * @param context pipeline slot to reply from
   */
  public override close(context: HandlerContext): void {
    const now = performance.now()

    for (const peer of this.registry.peers) {
      if (peer.state !== 'connected') continue

      this.send(context, peer, now, true)
      if (ReliableHandler.isConnected(peer)) this.sendDisconnect(context, peer)
    }

    context.flush()
    this.stop(context)
    void context.close()
  }

  /**
   * Starts the tick timer, and the handshake on a client
   * @param context pipeline slot to reply from
   */
  private start(context: HandlerContext): void {
    if (this.timer !== null) return

    this.wokenTo = Math.floor(performance.now() / ReliableHandler.restStep)
    this.timer = setInterval((): void => {
      this.update(context)
    }, this.settings.tick)
    this.timer.unref()

    const server = this.settings.server
    if (this.settings.role !== 'client' || server === null) return
    const peer = this.createPeer(
      server,
      0,
      ReliableHandler.random(),
      this.terms,
    )
    this.server = peer
    this.registry.add(peer)
    this.awake.add(peer)
    this.connectStartedAt = performance.now()
    this.sendConnect(context, peer, this.connectStartedAt)
  }

  /**
   * Stops ticking and says goodbye to every peer
   * @param context pipeline slot to tell
   */
  private stop(context: HandlerContext): void {
    if (this.timer !== null) clearInterval(this.timer)
    if (this.ackTimer !== null) clearTimeout(this.ackTimer)
    this.timer = null
    this.ackTimer = null
    this.burstNow = -1
    this.challengePending = false
    this.challengeUsed = 0
    this.gone.length = 0
    this.goneReasons.length = 0

    const connected = [...this.registry.peers].filter(
      (peer: ReliablePeer): boolean => peer.state === 'connected',
    )
    for (const peer of this.registry.peers) peer.state = 'closed'
    this.registry.clear()
    for (const peer of this.dirty) peer.dirty = false
    this.dirty.clear()
    for (const peer of this.flushing) peer.dirty = false
    this.flushing.clear()
    this.acking.clear()
    this.awake.clear()
    this.resting.clear()
    this.connecting.reject(new Error('Channel is closed'))

    for (const peer of connected) {
      context.fireUserEventTriggered(new PeerDisconnected(peer, 'local'))
    }
  }

  /**
   * Builds a peer wired up to this handler
   * @param address where it lives
   * @param session session id, or 0
   * @param salt the client's handshake number
   * @param terms limits both ends agreed on
   */
  private createPeer(
    address: PacketAddress,
    session: number,
    salt: number,
    terms: Terms,
  ): ReliablePeer {
    const settings = this.settings
    const mtu =
      settings.encryption === null
        ? terms.mtu
        : terms.mtu - PacketCipher.overhead
    const payload = mtu - dataHeaderSize - messageHeaderSize

    return new ReliablePeer(
      {
        address,
        session,
        salt,
        lanes: settings.lanes,
        mtu,
        window: terms.window,
        keepalive: settings.keepalive,
        maxMessageSize: Math.min(
          terms.maxMessageSize,
          payload * Math.min(255, terms.window),
        ),
        maxQueuedBytes: settings.maxQueuedBytes,
        maxResends: settings.maxResends,
        congestion: settings.congestion,
        maxSendRate: settings.maxSendRate,
        pacing: settings.pacing,
        maxPacketsPerSecond: settings.maxPacketsPerSecond,
      },
      this.wake,
    )
  }

  /**
   * Hands a data packet to its peer and passes on what comes out
   * @param context pipeline slot to reply from
   * @param bytes the packet
   * @param sender who sent it
   * @param now current time in ms
   */
  private data(
    context: HandlerContext,
    bytes: Uint8Array,
    sender: PacketAddress,
    now: number,
  ): void {
    if (bytes.length < dataHeaderSize) {
      this.malformed += 1
      return
    }

    const peer = this.server ?? this.registry.find(sender)
    if (peer?.state !== 'connected' || peer.session !== readUint32(bytes, 1)) {
      this.stale += 1
      return
    }

    const messages: ReliableMessage[] =
      this.arrivals.length === 0 ? this.arrivals : []
    try {
      const receipt = peer.receive(bytes, now, messages)
      if (receipt !== Receipt.taken) this.count(receipt)
      if (peer.authFailed) {
        this.drop(context, peer, 'local')
        return
      }

      if (peer.hasWork) this.schedule(peer)
      else if (peer.owesAck) this.delayAck(peer)

      for (const received of messages) context.fireChannelRead(received)
    } finally {
      messages.length = 0
    }
  }

  /**
   * Counts a packet the peer refused
   * @param receipt what the peer made of it
   */
  private count(receipt: number): void {
    if (receipt === Receipt.stale) this.stale += 1
    else if (receipt === Receipt.replayed) this.replayed += 1
    else if (receipt === Receipt.malformed) this.malformed += 1
  }

  /**
   * A client asking to connect
   * @param context pipeline slot to reply from
   * @param bytes the packet
   * @param sender who sent it
   * @param now current time in ms
   */
  private connect(
    context: HandlerContext,
    bytes: Uint8Array,
    sender: PacketAddress,
    now: number,
  ): void {
    if (this.settings.role !== 'server' || !isOurs(bytes)) {
      this.malformed += 1
      return
    }

    if (bytes.length < connectSize) {
      this.malformed += 1
      return
    }

    if (bytes[ConnectField.version] !== protocolVersion) {
      const salt = readUint32(bytes, ConnectField.salt)
      this.refuse(context, sender, salt, RefuseReason.version)
      return
    }

    const salt = readUint32(bytes, ConnectField.salt)
    const existing = this.registry.find(sender)
    if (existing?.salt === salt) {
      this.sendAccept(context, existing)
      return
    }

    if (
      existing === undefined &&
      this.settings.admit !== null &&
      !this.settings.admit(sender.hostname)
    ) {
      this.handshakesRefused += 1
      return
    }

    if (
      existing !== undefined &&
      now - existing.createdAt < ReliableHandler.resaltAfter
    ) {
      this.handshakesRefused += 1
      return
    }

    const time = readUint32(bytes, ConnectField.time)
    const cookie = bytes.subarray(
      ConnectField.cookie,
      ConnectField.cookie + cookieSize,
    )
    if (!this.cookies.verify(sender, salt, time, cookie)) {
      if (
        this.settings.maxChallengesPerSecond > 0 &&
        !this.allowChallenge(now)
      ) {
        this.handshakesRefused += 1
        return
      }

      const issued = CookieJar.now()
      const packet = this.challengeBytes(context, sender, salt, issued)
      this.emit(context, packet, sender)
      this.challengePending = true
      return
    }

    const theirs = Terms.read(bytes, ConnectField.terms)
    if (theirs.refusal() !== null) {
      this.malformed += 1
      return
    }

    const reason = this.barred(bytes, sender, theirs, existing)
    if (reason !== 0) {
      this.cookies.spend(cookie, sender)
      this.refuse(context, sender, salt, reason)
      return
    }

    if (!this.cookies.spend(cookie, sender)) {
      this.refuse(context, sender, salt, RefuseReason.full)
      return
    }

    const peer = this.createPeer(
      sender,
      ReliableHandler.random(),
      salt,
      this.terms.meet(theirs),
    )
    if (!this.arm(peer, bytes)) {
      this.refuse(context, sender, salt, RefuseReason.key)
      return
    }

    this.admit(context, peer, existing, now)
  }

  /**
   * Builds a challenge packet using a reused scratch slice if safe
   * @param context pipeline slot to reply from
   * @param sender where the client is
   * @param salt the client's handshake number
   * @param issued seconds the cookie was issued at
   */
  private challengeBytes(
    context: HandlerContext,
    sender: PacketAddress,
    salt: number,
    issued: number,
  ): Uint8Array {
    let bytes: Uint8Array | undefined
    if (
      this.settings.simulate === null &&
      context.writesToSocket &&
      this.datagram !== null
    ) {
      const views = this.challengePool()
      if (context.channel.pendingBytes === 0) this.challengeUsed = 0
      if (this.challengeUsed < views.length) {
        bytes = views[this.challengeUsed]
        this.challengeUsed += 1
      }
    }

    if (bytes === undefined) {
      bytes = new Uint8Array(challengeSize)
      bytes[0] = PacketKind.challenge
      writeUint32(bytes, 1, protocolMagic)
    }

    writeUint32(bytes, 5, salt)
    writeUint32(bytes, 9, issued)
    this.cookies.issueInto(sender, salt, issued, bytes, 13)
    return bytes
  }

  /**
   * Lazily allocates reusable 29-byte challenge packet views
   */
  private challengePool(): readonly Uint8Array[] {
    if (this.challengeViews !== null) return this.challengeViews

    const count = ReliableHandler.challengePoolSize
    const slab = new Uint8Array(count * challengeSize)
    const views: Uint8Array[] = []
    for (let index = 0; index < count; index++) {
      const start = index * challengeSize
      const view = slab.subarray(start, start + challengeSize)
      view[0] = PacketKind.challenge
      writeUint32(view, 1, protocolMagic)
      views.push(view)
    }

    this.challengeViews = views
    return views
  }

  /**
   * Consumes one token from the outbound challenge rate limiter
   * @param now current time in ms
   */
  private allowChallenge(now: number): boolean {
    const rate = this.settings.maxChallengesPerSecond
    const elapsed = now - this.challengeRefilledAt
    if (elapsed > 0) {
      this.challengeTokens = Math.min(
        rate,
        this.challengeTokens + (rate * elapsed) / 1000,
      )
      this.challengeRefilledAt = now
    }

    if (this.challengeTokens < 1) return false

    this.challengeTokens -= 1
    return true
  }

  /**
   * Why a client that proved its address can't come in, or 0
   * @param bytes its connect packet
   * @param sender where it is
   * @param theirs the client's limits
   * @param existing the old peer at that address, or undefined
   */
  private barred(
    bytes: Uint8Array,
    sender: PacketAddress,
    theirs: Terms,
    existing: ReliablePeer | undefined,
  ): number {
    const settings = this.settings
    const encrypted = ((bytes[ConnectField.flags] ?? 0) & encryptFlag) !== 0
    if (!this.terms.matches(theirs)) return RefuseReason.lanes
    if (encrypted !== (settings.encryption !== null)) {
      return RefuseReason.encryption
    }

    if (existing !== undefined) return 0
    if (this.registry.size >= settings.maxPeers) return RefuseReason.full

    const crowded = this.registry.near(sender) >= settings.maxPeersPerAddress
    return crowded ? RefuseReason.full : 0
  }

  /**
   * Gives a new peer its cipher, or false
   * @param peer the new peer
   * @param bytes the client's connect packet
   */
  private arm(peer: ReliablePeer, bytes: Uint8Array): boolean {
    const encryption = this.settings.encryption
    if (encryption === null) return true

    const key = bytes.subarray(ConnectField.key, ConnectField.key + keySize)
    try {
      peer.cipher = PacketCipher.derive(
        encryption.keyPair,
        key,
        keySalt(peer.salt, peer.session),
        false,
      )
    } catch {
      return false
    }

    return true
  }

  /**
   * Refuses a client
   * @param context pipeline slot to reply from
   * @param sender who to tell
   * @param salt the client's handshake number
   * @param reason one of RefuseReason
   */
  private refuse(
    context: HandlerContext,
    sender: PacketAddress,
    salt: number,
    reason: number,
  ): void {
    this.handshakesRefused += 1
    this.emit(context, refusePacket(salt, reason), sender)
    context.flush()
  }

  /**
   * Lets a checked client in, replacing an old session from the same address
   * @param context pipeline slot to reply from
   * @param peer the new peer
   * @param existing the old peer at that address, or undefined
   * @param now current time in ms
   */
  private admit(
    context: HandlerContext,
    peer: ReliablePeer,
    existing: ReliablePeer | undefined,
    now: number,
  ): void {
    peer.state = 'connected'
    peer.lastReceivedAt = now
    if (existing !== undefined) this.drop(context, existing, 'closed')
    this.registry.add(peer)
    this.awake.add(peer)
    this.sendAccept(context, peer)
    context.fireUserEventTriggered(new PeerConnected(peer))
  }

  /**
   * Server wants the cookie back
   * @param context pipeline slot to reply from
   * @param bytes the packet
   * @param now current time in ms
   */
  private challenge(
    context: HandlerContext,
    bytes: Uint8Array,
    now: number,
  ): void {
    const peer = this.server
    if (peer?.state !== 'connecting' || bytes.length < challengeSize) return
    if (!isOurs(bytes) || readUint32(bytes, 5) !== peer.salt) {
      return
    }

    this.cookieTime = readUint32(bytes, 9)
    this.cookie = bytes.slice(13, 13 + cookieSize)
    this.sendConnect(context, peer, now)
  }

  /**
   * Server accepted this client
   * @param context pipeline slot to reply from
   * @param bytes the packet
   * @param now current time in ms
   */
  private accept(
    context: HandlerContext,
    bytes: Uint8Array,
    now: number,
  ): void {
    const old = this.server
    const encryption = this.settings.encryption
    const size = acceptSize + (encryption === null ? 0 : keySize)
    if (old?.state !== 'connecting') return
    if (bytes.length < size || !isOurs(bytes)) {
      this.malformed += 1
      return
    }

    const theirs = Terms.read(bytes, acceptTerms)
    if (readUint32(bytes, 5) !== old.salt || theirs.refusal() !== null) {
      this.malformed += 1
      return
    }

    const peer = this.createPeer(
      old.address,
      readUint32(bytes, 9),
      old.salt,
      this.terms.meet(theirs),
    )
    if (encryption !== null) {
      const key = bytes.subarray(acceptSize, acceptSize + keySize)
      const pinned = encryption.serverPublicKey
      if (pinned !== null && !Buffer.from(pinned).equals(key)) {
        this.fail(old, 'Server key does not match')
        return
      }

      try {
        peer.cipher = PacketCipher.derive(
          encryption.keyPair,
          key,
          keySalt(peer.salt, peer.session),
          true,
        )
      } catch {
        this.fail(old, 'Server key does not match')
        return
      }
    }

    old.state = 'closed'
    peer.state = 'connected'
    peer.lastReceivedAt = now
    this.server = peer
    this.registry.add(peer)
    this.awake.add(peer)
    this.connecting.resolve(peer)
    this.schedule(peer)
    context.fireUserEventTriggered(new PeerConnected(peer))
  }

  /**
   * Server refused this client
   * @param bytes the packet
   */
  private refused(bytes: Uint8Array): void {
    const peer = this.server
    if (peer?.state !== 'connecting') return
    if (bytes.length < refuseSize || !isOurs(bytes)) {
      this.malformed += 1
      return
    }

    if (readUint32(bytes, 5) !== peer.salt) return

    this.fail(peer, refusalMessage(bytes[9] ?? 0))
  }

  /**
   * Gives up on connecting, with the reason
   * @param peer the client's peer for the server
   * @param message why it can't connect
   */
  private fail(peer: ReliablePeer, message: string): void {
    peer.state = 'closed'
    this.registry.remove(peer)
    this.rouse(peer)
    this.awake.delete(peer)
    this.connecting.reject(new Error(message))
  }

  /**
   * A peer hanging up
   * @param context pipeline slot to reply from
   * @param bytes the packet
   * @param sender who sent it
   * @param now current time in ms
   */
  private hangup(
    context: HandlerContext,
    bytes: Uint8Array,
    sender: PacketAddress,
    now: number,
  ): void {
    const peer = this.server ?? this.registry.find(sender)
    if (
      bytes.length < dataHeaderSize ||
      peer?.state !== 'connected' ||
      peer.session !== readUint32(bytes, 1)
    ) {
      this.stale += 1
      return
    }

    if (peer.cipher !== null) {
      const receipt = peer.authenticate(bytes, now)
      if (receipt !== Receipt.taken) {
        this.count(receipt)
        if (peer.authFailed) this.drop(context, peer, 'local')
        return
      }
    }

    this.drop(context, peer, 'closed')
  }

  /**
   * Forgets a peer and tells the pipeline
   * @param context pipeline slot to reply from
   * @param peer the peer to drop
   * @param reason why
   */
  private drop(
    context: HandlerContext,
    peer: ReliablePeer,
    reason: DisconnectReason,
  ): void {
    const wasConnecting = peer.state === 'connecting'
    peer.state = 'closed'
    this.registry.remove(peer)
    this.rouse(peer)
    this.awake.delete(peer)
    peer.dirty = false
    this.dirty.delete(peer)
    this.acking.delete(peer)
    if (wasConnecting) {
      this.connecting.reject(new Error('Connection timed out'))
      return
    }

    context.fireUserEventTriggered(new PeerDisconnected(peer, reason))
  }

  /**
   * Whether earlier sends are still stuck behind the socket
   * @param context pipeline slot the packets leave from
   */
  private static isBacked(context: HandlerContext): boolean {
    return context.channel.pendingBytes > ReliableHandler.backlogLimit
  }

  /**
   * Puts a resting peer back among the ones every tick looks at
   * @param peer the peer
   */
  private rouse(peer: ReliablePeer): void {
    const slot = peer.restingIn
    if (slot < 0) return

    const resting = this.resting.get(slot)
    resting?.delete(peer)
    if (resting?.size === 0) this.resting.delete(slot)
    peer.restingIn = -1
    this.awake.add(peer)
  }

  /**
   * Takes a quiet peer out of the tick
   * @param peer the peer
   * @param now current time in ms
   */
  private rest(peer: ReliablePeer, now: number): void {
    const step = ReliableHandler.restStep
    const until = Math.min(
      peer.quietUntil,
      peer.lastReceivedAt + this.settings.timeout,
    )
    if (until - now < step * 2) return

    const slot = Math.floor(until / step)
    const resting = this.resting.get(slot)
    if (resting === undefined) {
      this.resting.set(slot, new Set<ReliablePeer>([peer]))
    } else {
      resting.add(peer)
    }

    peer.restingIn = slot
    this.awake.delete(peer)
  }

  /**
   * Wakes the resting peers whose slot has come
   * @param now current time in ms
   */
  private wakeDue(now: number): void {
    const slot = Math.floor(now / ReliableHandler.restStep)
    if (this.resting.size === 0) {
      this.wokenTo = slot
      return
    }

    for (let due = this.wokenTo + 1; due <= slot; due++) {
      const resting = this.resting.get(due)
      if (resting === undefined) continue

      this.resting.delete(due)
      for (const peer of resting) {
        peer.restingIn = -1
        this.awake.add(peer)
      }
    }

    this.wokenTo = slot
  }

  /**
   * Notes a peer as having something to send and flushes on the next microtask
   * @param peer the peer
   */
  private schedule(peer: ReliablePeer): void {
    if (peer.restingIn >= 0) this.rouse(peer)
    if (peer.dirty) return

    peer.dirty = true
    this.dirty.add(peer)
    if (this.scheduled) return

    this.scheduled = true
    queueMicrotask(this.flushTask)
  }

  /**
   * Holds a lone ack back briefly in case something can ride along with it
   * @param peer the peer owed an ack
   */
  private delayAck(peer: ReliablePeer): void {
    this.acking.add(peer)
    if (this.ackTimer !== null) return

    this.ackTimer = setTimeout(this.ackFlushTask, this.settings.ackDelay)
  }

  /**
   * Sends the acks that waited
   * @param context pipeline slot to reply from
   */
  private flushAcks(context: HandlerContext): void {
    if (this.acking.size === 0) return

    const now = performance.now()
    this.backed = ReliableHandler.isBacked(context)

    let wrote = false
    for (const peer of this.acking) {
      if (peer.state === 'connected' && peer.owesAck) {
        if (this.send(context, peer, now, true)) wrote = true
      }
    }

    this.acking.clear()
    if (wrote) context.flush()
  }

  /**
   * Sends whatever the dirty peers have queued
   * @param context pipeline slot to reply from
   */
  private flushDirty(context: HandlerContext): void {
    this.scheduled = false
    const dirty = this.dirty
    if (dirty.size === 0) return

    const now = performance.now()
    this.backed = ReliableHandler.isBacked(context)
    this.dirty = this.flushing
    this.flushing = dirty

    let wrote = false
    for (const peer of dirty) {
      peer.dirty = false
      if (peer.state !== 'connected') continue
      if (this.send(context, peer, now, false)) wrote = true
      if (ReliableHandler.isConnected(peer) && peer.owesAck) {
        this.delayAck(peer)
      }
    }

    dirty.clear()
    if (wrote) context.flush()
  }

  /**
   * One tick, handles timeouts, resends, acks and keep-alives for every peer
   * @param context pipeline slot to reply from
   */
  private update(context: HandlerContext): void {
    const now = performance.now()
    const settings = this.settings
    const server = this.server
    if (server?.state === 'connecting') {
      if (now - this.connectStartedAt > settings.timeout) {
        this.drop(context, server, 'timeout')
        return
      }

      if (now - this.lastConnectAt >= ReliableHandler.connectInterval) {
        this.sendConnect(context, server, now)
      }
    }

    this.backed = ReliableHandler.isBacked(context)
    this.wakeDue(now)

    let wrote = false
    const gone = this.gone
    const reasons = this.goneReasons
    for (const peer of this.awake) {
      if (peer.state !== 'connected') continue
      if (now - peer.lastReceivedAt > settings.timeout) {
        gone.push(peer)
        reasons.push('timeout')
      } else if (peer.failed || peer.closing) {
        this.send(context, peer, now, true)
        if (ReliableHandler.isConnected(peer)) {
          this.sendDisconnect(context, peer)
          wrote = true
          gone.push(peer)
          reasons.push(peer.failed ? 'resends' : 'local')
        }
      } else {
        if (peer.isDue(now) && this.send(context, peer, now, true)) {
          wrote = true
        }

        if (ReliableHandler.isConnected(peer)) this.rest(peer, now)
      }
    }

    if (wrote) context.flush()

    if (gone.length > 0) {
      try {
        for (let index = 0; index < gone.length; index++) {
          const peer = gone[index]
          const reason = reasons[index]
          if (peer !== undefined && reason !== undefined) {
            this.drop(context, peer, reason)
          }
        }
      } finally {
        gone.length = 0
        reasons.length = 0
      }
    }
  }

  /**
   * Whether a peer is still connected after a send pass
   * @param peer the peer
   */
  private static isConnected(peer: ReliablePeer): boolean {
    return peer.state === 'connected'
  }

  /**
   * Packs a peer's packets and writes them
   * @param context pipeline slot to reply from
   * @param peer the peer
   * @param now current time in ms
   * @param force send a lone ack if one is owed
   */
  private send(
    context: HandlerContext,
    peer: ReliablePeer,
    now: number,
    force: boolean,
  ): boolean {
    if (this.backed) return false

    const outbox = this.outbox
    try {
      peer.pack(now, outbox, force)
    } catch {
      outbox.length = 0
      this.drop(context, peer, 'local')
      return false
    }

    if (outbox.length === 0) return false

    for (const bytes of outbox) this.emit(context, bytes, peer.address)

    outbox.length = 0
    return true
  }

  /**
   * Writes one packet, through the simulator if it's on
   * @param context pipeline slot to reply from
   * @param bytes the packet
   * @param address where it goes
   */
  private emit(
    context: HandlerContext,
    bytes: Uint8Array,
    address: PacketAddress,
  ): void {
    const simulate = this.settings.simulate
    if (simulate === null) {
      this.writePacket(context, bytes, address)
      return
    }

    if (Math.random() < simulate.loss) return

    const copies = Math.random() < simulate.duplicate ? 2 : 1
    for (let copy = 0; copy < copies; copy++) {
      const delay = simulate.latency + Math.random() * simulate.jitter
      if (delay <= 0) {
        this.writePacket(context, bytes, address)
        continue
      }

      setTimeout((): void => {
        if (context.channel.isActive) {
          this.writePacket(context, bytes, address)
          context.flush()
        }
      }, delay)
    }
  }

  /**
   * Queues a raw packet directly on DatagramOutbound if nothing intercepts writes
   * @param context pipeline slot to reply from
   * @param bytes finished packet bytes
   * @param address destination address
   */
  private writePacket(
    context: HandlerContext,
    bytes: Uint8Array,
    address: PacketAddress,
  ): void {
    if (
      context.writesToSocket &&
      this.datagram?.queueRaw(bytes, address) === true
    ) {
      return
    }

    context.write(new DatagramPacket(bytes, address))
  }

  /**
   * Sends the padded connect packet
   * @param context pipeline slot to reply from
   * @param peer the client's peer for the server
   * @param now current time in ms
   */
  private sendConnect(
    context: HandlerContext,
    peer: ReliablePeer,
    now: number,
  ): void {
    const publicKey = this.settings.encryption?.keyPair.publicKey ?? null

    this.lastConnectAt = now
    this.emit(
      context,
      connectPacket(
        peer.salt,
        this.cookieTime,
        this.cookie,
        publicKey,
        this.terms,
      ),
      peer.address,
    )
    context.flush()
  }

  /**
   * Sends the server's accept packet
   * @param context pipeline slot to reply from
   * @param peer the new peer
   */
  private sendAccept(context: HandlerContext, peer: ReliablePeer): void {
    const publicKey = this.settings.encryption?.keyPair.publicKey ?? null

    this.emit(
      context,
      acceptPacket(peer.salt, peer.session, publicKey, this.terms),
      peer.address,
    )
    context.flush()
  }

  /**
   * Sends a hang up
   * @param context pipeline slot to reply from
   * @param peer the peer
   */
  private sendDisconnect(context: HandlerContext, peer: ReliablePeer): void {
    const bytes = disconnectPacket(peer.session)
    if (peer.cipher === null) {
      this.writePacket(context, bytes, peer.address)
      return
    }

    let sealed: Uint8Array
    try {
      sealed = peer.cipher.seal(bytes)
    } catch {
      return
    }

    this.writePacket(context, sealed, peer.address)
  }

  /**
   * A random non-zero 32 bit number
   */
  private static random(): number {
    const value = crypto.getRandomValues(new Uint32Array(1))[0] ?? 0

    return value === 0 ? 1 : value
  }
}
