import { ByteBuf, ByteBufPool } from '../../buffer/index.ts'
import {
  Channel,
  type ChannelHandler,
  type ChannelOptions,
} from '../../channel/index.ts'
import { ChannelProbe } from '../../inspection/channel/index.ts'
import type { ConnectionSource } from '../../inspection/connection/index.ts'
import { ListenerProbe } from '../../inspection/listener/index.ts'
import type { ProbedThread } from '../../inspection/thread/index.ts'
import type { ConnectionSplitter } from '../../inspection/splitter/index.ts'
import type { ReliablePeer } from '../../reliable/peer/peer/index.ts'
import { DatagramOutbound } from '../outbound/index.ts'
import { DatagramPacket, type PacketAddress } from '../packet/index.ts'
import type { DatagramTransport } from '../transport/index.ts'

/**
 * UDP flavour of a channel, its pipeline deals in DatagramPackets
 * @class
 */
export class DatagramChannel extends Channel {
  /**
   * Home for packet contents, keeps nothing so released bytes aren't held
   */
  private static readonly discard: ByteBufPool = new ByteBufPool(0)

  /**
   * The UDP transport underneath
   */
  private readonly udpTransport: DatagramTransport

  /**
   * Outbound queue paired with this channel
   */
  private readonly sender: DatagramOutbound

  /**
   * Whether received packets are reused
   */
  private readonly pooled: boolean

  /**
   * Packet ready for the next datagram, or null
   */
  private spare: DatagramPacket | null

  /**
   * Direct-mapped cache of recent senders keyed by low port bits
   */
  private readonly senders: (PacketAddress | undefined)[]

  /**
   * Fires read complete once the socket's burst is over
   */
  private readonly burstEnd: () => void

  /**
   * Whether packets came in and read complete hasn't fired yet
   */
  private bursting: boolean

  /**
   * Normally built by DatagramBootstrap rather than by hand
   * @param transport wraps the bound UDP socket
   * @param options same knobs as any other channel
   * @param pooled whether received packets are reused
   */
  public constructor(
    transport: DatagramTransport,
    options: ChannelOptions,
    pooled = false,
  ) {
    const built: DatagramOutbound[] = []
    super(transport, {
      ...options,
      /**
       * Builds the packet queue and keeps hold of it
       */
      outbound: (_transport, limits, events): DatagramOutbound => {
        const queue = new DatagramOutbound(transport, limits, events)
        built.push(queue)
        return queue
      },
    })

    const [outbound] = built
    if (outbound === undefined) throw new Error('Outbound is missing')

    this.udpTransport = transport
    this.sender = outbound
    this.pooled = pooled
    this.spare = null
    this.senders = new Array<PacketAddress | undefined>(4096)
    this.bursting = false
    this.burstEnd = (): void => {
      this.bursting = false
      this.completeRead()
      this.sender.endBurst()
    }
    transport.bind(this)
  }

  /**
   * Reads a packet now and fires read complete once for the whole burst
   * @param message what arrived
   * @param size bytes it counts for
   */
  public override receive(message: unknown, size: number): void {
    if (!this.bursting) {
      this.bursting = true
      this.sender.beginBurst()
      setImmediate(this.burstEnd)
    }

    this.receivePart(message, size)
  }

  /**
   * Hands a datagram to the pipeline, in a reused packet if it can
   * @param bytes the payload
   * @param hostname where it came from
   * @param port the sender's port
   */
  public receiveDatagram(
    bytes: Uint8Array,
    hostname: string,
    port: number,
  ): void {
    const sender = this.senderOf(hostname, port)
    if (!this.pooled || this.isReadPaused || this.isReading) {
      this.receive(
        new DatagramPacket(ByteBuf.wrap(bytes), null, sender),
        bytes.length,
      )
      return
    }

    const packet =
      this.spare ?? new DatagramPacket(ByteBuf.forPool(DatagramChannel.discard))
    this.spare = null
    DatagramPacket.wrapInto(bytes, sender, packet)

    this.receive(packet, bytes.length)
    if (!this.hasPaused() && packet.content.release() && !ByteBuf.debugFrames) {
      packet.content.clearBacking()
      this.spare = packet
    }
  }

  /**
   * Packets thrown away on a full queue, a failed send or a full read backlog
   */
  public get droppedPackets(): number {
    return this.udpTransport.dropped
  }

  /**
   * Local address, read fresh from the socket
   */
  public get localAddress(): PacketAddress {
    return {
      hostname: this.udpTransport.socket.hostname,
      port: this.udpTransport.socket.port,
    }
  }

  /**
   * How the threads that hold its sockets are doing, none without any
   */
  public threads(): readonly ProbedThread[] {
    return this.udpTransport.socket.threads?.() ?? []
  }

  /**
   * Looks at every peer up close, or at the socket if nobody splits it up
   */
  public probe(): ListenerProbe<Channel> | ListenerProbe<ReliablePeer> {
    const { hostname, port } = this.localAddress
    const address = ListenerProbe.join(hostname, port)
    const threads = (): readonly ProbedThread[] => this.threads()
    for (const name of this.pipeline.names()) {
      const handler = this.pipeline.get(name)
      if (DatagramChannel.splits(handler))
        return handler.probe(this, address, threads)
    }

    return new ListenerProbe<Channel>({
      transport: 'udp',
      address,
      threads,
      list: (): Iterable<Channel> => (this.isActive ? [this] : []),
      has: (source: ConnectionSource): source is Channel => source === this,
      build: (channel: Channel, isNew: boolean): ChannelProbe =>
        new ChannelProbe(channel, 'udp', null, isNew),
    })
  }

  /**
   * Whether a handler has many connections on the channel
   * @param handler the handler, or null
   */
  private static splits(
    handler: ChannelHandler | null,
  ): handler is ChannelHandler & ConnectionSplitter {
    return (
      handler !== null &&
      'probe' in handler &&
      typeof handler.probe === 'function'
    )
  }

  /**
   * True once connected to a single peer, false for a free-for-all socket
   */
  public get isConnected(): boolean {
    return this.udpTransport.isConnected
  }

  /**
   * Queues raw packet bytes directly on the outbound queue if undecorated
   * @param bytes payload bytes
   * @param recipient destination address
   * @param owned whether the caller will not mutate bytes afterwards
   */
  public queueRaw(
    bytes: Uint8Array,
    recipient: PacketAddress,
    owned = false,
  ): boolean {
    if (this.outboundSink !== this.sender) return false

    try {
      this.sender.sendRaw(bytes, recipient, owned)
    } catch (error) {
      this.pipeline.fireExceptionCaught(error)
    }

    return true
  }

  /**
   * Fans one payload out in a single syscall, bypassing the pipeline
   * @param content already encoded, nothing will touch it
   * @param recipients everyone who should get a copy
   */
  public sendMany(
    content: ByteBuf | Uint8Array,
    recipients: readonly PacketAddress[],
  ): number {
    const bytes = content instanceof ByteBuf ? content.toUint8Array() : content

    return this.udpTransport.sendMany(bytes, recipients)
  }

  /**
   * Needed before sending to something like 255.255.255.255
   * @param enabled turn SO_BROADCAST on or off
   */
  public setBroadcast(enabled: boolean): this {
    this.udpTransport.socket.setBroadcast(enabled)
    return this
  }

  /**
   * Caps how many routers a packet can pass through
   * @param ttl hop limit for outgoing packets
   */
  public setTtl(ttl: number): this {
    this.udpTransport.socket.setTTL(ttl)
    return this
  }

  /**
   * Starts receiving multicast traffic for a group
   * @param group multicast address to join
   * @param interfaceAddress local interface to join on, or null to let the OS pick
   */
  public joinGroup(
    group: string,
    interfaceAddress: string | null = null,
  ): boolean {
    return interfaceAddress === null
      ? this.udpTransport.socket.addMembership(group)
      : this.udpTransport.socket.addMembership(group, interfaceAddress)
  }

  /**
   * Undoes joinGroup
   * @param group multicast address to leave
   * @param interfaceAddress same interface it was joined on, or null
   */
  public leaveGroup(
    group: string,
    interfaceAddress: string | null = null,
  ): boolean {
    return interfaceAddress === null
      ? this.udpTransport.socket.dropMembership(group)
      : this.udpTransport.socket.dropMembership(group, interfaceAddress)
  }

  /**
   * Drops and counts a packet the backlog has no room for
   */
  protected override overflow(): void {
    this.udpTransport.lose(1)
  }

  /**
   * Sender of a datagram, the last one again if nothing changed
   * @param hostname where it came from
   * @param port the sender's port
   */
  private senderOf(hostname: string, port: number): PacketAddress {
    const slot = port & 4095
    const cached = this.senders[slot]
    if (cached?.port === port && cached.hostname === hostname) return cached

    const sender: PacketAddress = { hostname, port }
    this.senders[slot] = sender
    return sender
  }
}
