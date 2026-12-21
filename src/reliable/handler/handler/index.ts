import type { HandlerContext } from '../../../channel/context/index.ts'
import { DuplexHandlerAdapter } from '../../../channel/handler/duplex/index.ts'
import type { Outcome } from '../../../channel/handler/index.ts'
import {
  DatagramPacket,
  type PacketAddress,
} from '../../../datagram/packet/index.ts'
import { type KeyPair, PacketCipher } from '../../cipher/index.ts'
import { readUint32 } from '../../handshake/index.ts'
import type { LaneOptions } from '../../lane/index.ts'
import { PeerDisconnected, ReliableMessage } from '../../message/index.ts'
import { PacketKind, dataHeaderSize } from '../../packet/index.ts'
import { Receipt, type ReliablePeer } from '../../peer/index.ts'
import { PeerRegistry } from '../../registry/index.ts'
import { Terms } from '../../terms/index.ts'
import { ClientHandshake } from '../client/index.ts'
import { HandlerCounters } from '../counters/index.ts'
import { PeerFactory } from '../factory/index.ts'
import type { ReliableOptions } from '../options/index.ts'
import { PeerScheduler } from '../scheduler/index.ts'
import { ServerHandshake } from '../server/index.ts'
import { HandlerSettings } from '../settings/index.ts'
import type { HandlerSnapshot } from '../snapshot/index.ts'
import { PacketTransport } from '../transport/index.ts'

/**
 * Reliable UDP on a DatagramChannel, turns packets into ReliableMessages and back
 * @class
 */
export class ReliableHandler extends DuplexHandlerAdapter {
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
   * Peers by address
   */
  private readonly registry: PeerRegistry

  /**
   * Outbound packet writer and simulator
   */
  private readonly transport: PacketTransport

  /**
   * Tick timer, resting wheel and flush scheduler
   */
  private readonly scheduler: PeerScheduler

  /**
   * Server cookie and admission handshake gate
   */
  private readonly serverHandshake: ServerHandshake

  /**
   * Client connect and accept handshake controller
   */
  private readonly clientHandshake: ClientHandshake

  /**
   * Messages one data packet let out, emptied after each one
   */
  private readonly arrivals: ReliableMessage[]

  /**
   * Cached burst timestamp during inbound reads, or -1
   */
  private burstNow: number

  /**
   * Bound per-tick client handshake check
   */
  private readonly tickClient: (context: HandlerContext, now: number) => boolean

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
    this.registry = new PeerRegistry()
    this.transport = new PacketTransport(settings.simulate)
    this.scheduler = new PeerScheduler(
      settings,
      this.registry,
      this.transport,
      (): void => {
        this.clientHandshake.reject(new Error('Connection timed out'))
      },
    )
    const factory = new PeerFactory(settings, this.scheduler.wake)
    this.serverHandshake = new ServerHandshake(
      settings,
      terms,
      this.registry,
      this.transport,
      this.counters,
      this.scheduler,
      factory,
    )
    this.clientHandshake = new ClientHandshake(
      settings,
      terms,
      this.registry,
      this.transport,
      this.counters,
      this.scheduler,
      factory,
    )
    this.arrivals = []
    this.burstNow = -1
    this.tickClient = (context: HandlerContext, now: number): boolean =>
      this.clientHandshake.tick(context, now)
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
    return this.clientHandshake.connected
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
    return this.settings.encryption?.keyPair.publicKey ?? null
  }

  /**
   * Totals so far
   */
  public snapshot(): HandlerSnapshot {
    return this.counters.snapshot(this.registry.size)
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
    this.clientHandshake.interrupt(error)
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

    const server = this.clientHandshake.server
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
      case PacketKind.connect:
        this.serverHandshake.connect(context, bytes, message.sender, now)
        return
      case PacketKind.challenge:
        this.clientHandshake.challenge(context, bytes, now)
        return
      case PacketKind.accept:
        this.clientHandshake.accept(context, bytes, now)
        return
      case PacketKind.disconnect:
        this.hangup(context, bytes, message.sender)
        return
      case PacketKind.refuse:
        this.clientHandshake.refused(bytes)
        return
    }

    this.counters.malformed += 1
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

      peer.close()
      this.scheduler.hangUp(context, peer, now)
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
    if (!this.scheduler.start(context, this.tickClient)) return

    this.clientHandshake.start(context)
  }

  /**
   * Stops ticking and says goodbye to every peer
   * @param context pipeline slot to tell
   */
  private stop(context: HandlerContext): void {
    this.burstNow = -1
    this.transport.reset()

    const connected = [...this.registry.peers].filter(
      (peer: ReliablePeer): boolean => peer.state === 'connected',
    )
    for (const peer of this.registry.peers) peer.state = 'closed'
    this.registry.clear()
    this.scheduler.stop()
    this.clientHandshake.reject(new Error('Channel is closed'))

    for (const peer of connected) {
      context.fireUserEventTriggered(new PeerDisconnected(peer, 'local'))
    }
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

    const peer = this.clientHandshake.server ?? this.registry.find(sender)
    if (peer?.state !== 'connected' || peer.session !== readUint32(bytes, 1)) {
      this.counters.stale += 1
      return
    }

    const messages: ReliableMessage[] =
      this.arrivals.length === 0 ? this.arrivals : []
    try {
      const receipt = peer.receive(bytes, now, messages)
      if (receipt !== Receipt.taken) this.counters.count(receipt)
      if (peer.authFailed) {
        this.expel(context, peer)
        return
      }

      if (peer.hasWork) this.scheduler.schedule(peer)
      else if (peer.owesAck) this.scheduler.delayAck(peer)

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
    const peer = this.clientHandshake.server ?? this.registry.find(sender)
    if (
      bytes.length < dataHeaderSize ||
      peer?.state !== 'connected' ||
      peer.session !== readUint32(bytes, 1)
    ) {
      this.counters.stale += 1
      return
    }

    const receipt = peer.authenticate(bytes)
    if (receipt !== Receipt.taken) {
      this.counters.count(receipt)
      if (peer.authFailed) this.expel(context, peer)
      return
    }

    this.scheduler.drop(context, peer, 'closed')
  }

  /**
   * Drops a peer whose session keeps getting forged packets
   * @param context pipeline slot to reply from
   * @param peer the peer
   */
  private expel(context: HandlerContext, peer: ReliablePeer): void {
    this.scheduler.fail(context, peer, new Error('Too many forged packets'))
  }
}
