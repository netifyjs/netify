import type { Channel } from '../../../channel/connection/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'
import { DuplexHandlerAdapter } from '../../../channel/handler/duplex/index.ts'
import type { Outcome } from '../../../channel/handler/index.ts'
import {
  DatagramPacket,
  type PacketAddress,
} from '../../../udp/packet/index.ts'
import type { ConnectionSource } from '../../../inspection/connection/index.ts'
import { ListenerProbe } from '../../../inspection/listener/index.ts'
import type { ConnectionSplitter } from '../../../inspection/splitter/index.ts'
import type { ProbedThread } from '../../../inspection/thread/index.ts'
import type { RuntimeTimeout } from '../../../runtime/types/index.ts'
import { type KeyPair, KeyExchange } from '../../cipher/index.ts'
import { readUint32 } from '../../handshake/index.ts'
import type { LaneOptions } from '../../lane/index.ts'
import { ReliableMessage } from '../../message/index.ts'
import { PacketKind, dataHeaderSize } from '../../packet/index.ts'
import {
  Receipt,
  type PeerEngine,
  type ReliablePeer,
} from '../../peer/index.ts'
import { PeerProbe } from '../../probe/peer/index.ts'
import { PeerRegistry } from '../../registry/index.ts'
import { Terms } from '../../terms/index.ts'
import { ClientHandshake } from '../client/index.ts'
import { HandlerCounters, type HandlerSnapshot } from '../counters/index.ts'
import { PeerFactory } from '../factory/index.ts'
import type { Handshake } from '../handshake/index.ts'
import { PeerLifecycle } from '../lifecycle/index.ts'
import { PeerScheduler } from '../scheduler/index.ts'
import { ServerHandshake } from '../server/index.ts'
import { HandlerSettings } from '../settings/index.ts'
import { PacketTransport } from '../transport/index.ts'
import { RestingWheel } from '../wheel/index.ts'
import type { EncryptionOptions } from '../encryption/index.ts'
import type { ReliableRole } from '../role/index.ts'
import type { SimulateOptions } from '../simulate/index.ts'

/**
 * Settings for ReliableHandler
 */
export type ReliableOptions = {
  /**
   * Server waits for peers, client connects to one
   */
  readonly role: ReliableRole

  /**
   * Target server address for client connections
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
   * What to call a peer, or null for its address
   */
  readonly nameOf?: (peer: ReliablePeer) => string | null

  /**
   * Inbound data packets per second allowed per peer, 0 for unlimited
   */
  readonly maxPacketsPerSecond?: number

  /**
   * Forged packets before an encrypted peer is dropped, no limit by default
   */
  readonly maxAuthFailures?: number

  /**
   * Outbound stateless challenge packets per second across all peers, 0 for unlimited
   */
  readonly maxChallengesPerSecond?: number
}

/**
 * Reliable UDP on a DatagramChannel, turns packets into ReliableMessages and back
 * @class
 */
export class ReliableHandler
  extends DuplexHandlerAdapter
  implements ConnectionSplitter
{
  /**
   * Reliable ordered on lane 0, unreliable on lane 1
   */
  public static readonly defaultLanes: readonly LaneOptions[] =
    HandlerSettings.defaultLanes

  /**
   * How often a client repeats its connect packet
   */
  public static readonly connectInterval: number =
    ClientHandshake.connectInterval

  /**
   * Milliseconds before a new salt from a peer's address can replace it
   */
  public static readonly resaltAfter: number = ServerHandshake.resaltAfter

  /**
   * Settings with defaults filled in
   */
  private readonly settings: HandlerSettings

  /**
   * Drop and refusal counters
   */
  private readonly counters: HandlerCounters

  /**
   * What to call a peer, or null
   */
  private readonly namer: ((peer: ReliablePeer) => string | null) | null

  /**
   * Peers by address
   */
  private readonly registry: PeerRegistry

  /**
   * Brings peers in and lets them go
   */
  private readonly lifecycle: PeerLifecycle

  /**
   * Outbound packet writer and simulator
   */
  private readonly transport: PacketTransport

  /**
   * Decides when packets go out
   */
  private readonly scheduler: PeerScheduler

  /**
   * This role's side of getting connected
   */
  private readonly handshake: Handshake

  /**
   * Messages one data packet let out, emptied after each one
   */
  private readonly arrivals: ReliableMessage[]

  /**
   * Cached burst timestamp during inbound reads, or -1
   */
  private burstNow: number

  /**
   * Tick timer, or null
   */
  private timer: RuntimeTimeout | null

  /**
   * Checks the settings and fills in defaults
   * @param options role, lanes and limits
   */
  public constructor(options: ReliableOptions) {
    super()

    const settings = HandlerSettings.resolve(options)
    const terms = Terms.of(
      settings.lanes,
      settings.window,
      settings.mtu,
      settings.maxMessageSize,
    )

    this.settings = settings
    this.counters = new HandlerCounters()
    this.namer = options.nameOf ?? null
    this.registry = new PeerRegistry()
    this.transport = new PacketTransport(settings.simulate)
    const wheel = new RestingWheel()
    this.lifecycle = new PeerLifecycle(this.registry, wheel)
    this.scheduler = new PeerScheduler(
      settings,
      wheel,
      this.lifecycle,
      this.transport,
    )
    const factory = new PeerFactory(settings, this.scheduler.wake)
    this.handshake =
      settings.role === 'client'
        ? new ClientHandshake(
            settings,
            terms,
            this.registry,
            this.transport,
            this.counters,
            this.lifecycle,
            this.scheduler,
            factory,
          )
        : new ServerHandshake(
            settings,
            terms,
            this.registry,
            this.transport,
            this.counters,
            this.lifecycle,
            factory,
          )
    this.arrivals = []
    this.burstNow = -1
    this.timer = null
  }

  /**
   * Makes keys for a server with a fixed identity
   */
  public static generateKeyPair(): KeyPair {
    return KeyExchange.generateKeyPair()
  }

  /**
   * Resolves with the server's peer, rejects on a server
   */
  public get connected(): Promise<ReliablePeer> {
    return this.handshake.connected
  }

  /**
   * Every known peer
   */
  public get peers(): ReadonlySet<ReliablePeer> {
    return this.registry.peers
  }

  /**
   * Public key, or null
   */
  public get publicKey(): Uint8Array | null {
    return this.settings.encryption?.exchange.publicKey ?? null
  }

  /**
   * Totals so far
   */
  public snapshot(): HandlerSnapshot {
    return this.counters.snapshot(this.registry.size)
  }

  /**
   * Looks at every peer up close
   * @param channel the channel it's on
   * @param address where the channel listens
   * @param threads how its connection threads are doing
   */
  public probe(
    channel: Channel,
    address: string,
    threads?: () => readonly ProbedThread[],
  ): ListenerProbe<ReliablePeer> {
    const { namer, registry } = this
    const handler =
      channel.pipeline
        .names()
        .find((name): boolean => channel.pipeline.get(name) === this) ?? ''

    return new ListenerProbe<ReliablePeer>({
      transport: 'udp',
      address,
      threads,
      list: (): Iterable<ReliablePeer> =>
        [...registry.peers].filter(
          ({ state }: ReliablePeer): boolean => state === 'connected',
        ),
      has: (source: ConnectionSource): source is ReliablePeer =>
        registry.peers.has(source as ReliablePeer),
      build: (peer: ReliablePeer, isNew: boolean): PeerProbe =>
        new PeerProbe(peer, { channel, handler, namer, isNew }),
    })
  }

  /**
   * Starts ticking if the channel is already up
   * @param context pipeline slot to reply from
   */
  public handlerAdded(context: HandlerContext): void {
    this.scheduler.setContext(context)
    this.transport.attach(context)
    if (context.channel.isActive) this.start(context)
  }

  /**
   * Stops ticking and says goodbye to every peer
   * @param context pipeline slot being removed
   */
  public handlerRemoved(context: HandlerContext): void {
    this.transport.detach()
    this.stop(context)
  }

  /**
   * Starts ticking and, on a client, connecting
   * @param context pipeline slot to reply from
   */
  public override channelActive(context: HandlerContext): Outcome {
    this.scheduler.setContext(context)
    this.transport.attach(context)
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
    this.transport.flushChallenges(context)
    context.fireChannelReadComplete()
  }

  /**
   * Gives up on connecting if the error came before the server answered
   * @param context pipeline slot to pass it on from
   * @param error whatever was thrown
   */
  public override exceptionCaught(
    context: HandlerContext,
    error: unknown,
  ): Outcome {
    this.handshake.interrupt(error)
    context.fireExceptionCaught(error)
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

    const server = this.handshake.server
    if (
      server !== null &&
      (message.sender.port !== server.address.port ||
        message.sender.hostname !== server.address.hostname)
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
      case PacketKind.disconnect:
        this.hangup(context, bytes, message.sender)
        return
    }

    this.handshake.read(context, bytes, message.sender, now)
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

    for (const engine of this.registry.engines) {
      if (engine.state !== 'connected') continue

      engine.close()
      this.scheduler.hangUp(context, engine, now)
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

    this.timer = setInterval((): void => {
      const now = performance.now()
      this.handshake.tick(context, now)
      this.scheduler.update(context, now)
    }, this.settings.tick)
    this.timer.unref()
    this.handshake.start(context)
  }

  /**
   * Stops ticking and says goodbye to every peer
   * @param context pipeline slot to tell
   */
  private stop(context: HandlerContext): void {
    this.burstNow = -1
    this.transport.reset()

    if (this.timer !== null) clearInterval(this.timer)
    this.timer = null
    this.scheduler.stop()
    this.handshake.stop(new Error('Channel is closed'))
    this.lifecycle.clear(context)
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
      this.counters.malformed += 1
      return
    }

    const engine = this.handshake.server ?? this.registry.find(sender)
    if (
      engine?.state !== 'connected' ||
      engine.session !== readUint32(bytes, 1)
    ) {
      this.counters.stale += 1
      return
    }

    const messages: ReliableMessage[] =
      this.arrivals.length === 0 ? this.arrivals : []
    try {
      const receipt = engine.receive(bytes, now, messages)
      if (receipt !== Receipt.taken) this.counters.count(receipt)
      if (engine.authFailed) {
        this.expel(context, engine)
        return
      }

      if (engine.hasWork) this.scheduler.schedule(engine)
      else if (engine.owesAck) this.scheduler.delayAck(engine)

      for (const received of messages) context.fireChannelRead(received)
    } finally {
      messages.length = 0
    }
  }

  /**
   * A peer hanging up
   * @param context pipeline slot to reply from
   * @param bytes the packet
   * @param sender who sent it
   */
  private hangup(
    context: HandlerContext,
    bytes: Uint8Array,
    sender: PacketAddress,
  ): void {
    const engine = this.handshake.server ?? this.registry.find(sender)
    if (
      bytes.length < dataHeaderSize ||
      engine?.state !== 'connected' ||
      engine.session !== readUint32(bytes, 1)
    ) {
      this.counters.stale += 1
      return
    }

    const receipt = engine.authenticate(bytes)
    if (receipt !== Receipt.taken) {
      this.counters.count(receipt)
      if (engine.authFailed) this.expel(context, engine)
      return
    }

    this.lifecycle.drop(context, engine, 'closed')
  }

  /**
   * Drops a peer whose session keeps getting forged packets
   * @param context pipeline slot to reply from
   * @param engine the peer
   */
  private expel(context: HandlerContext, engine: PeerEngine): void {
    this.scheduler.fail(context, engine, new Error('Too many forged packets'))
  }
}
