import { ByteBuf } from '../../buffer/index.ts'
import { Channel, type ChannelOptions } from '../../channel/index.ts'
import { DatagramOutbound } from '../outbound/index.ts'
import type { PacketAddress } from '../packet/index.ts'
import type { DatagramTransport } from '../transport/index.ts'

/**
 * UDP flavour of a channel, its pipeline deals in DatagramPackets
 * @class
 */
export class DatagramChannel extends Channel {
  /**
   * The UDP transport underneath
   */
  private readonly udpTransport: DatagramTransport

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
   */
  public constructor(transport: DatagramTransport, options: ChannelOptions) {
    super(transport, { ...options, outbound: DatagramOutbound.of })

    this.udpTransport = transport
    this.bursting = false
    this.burstEnd = (): void => {
      this.bursting = false
      this.completeRead()
    }
    transport.bind(this)
  }

  /**
   * Reads a packet now and fires read complete once for the whole burst
   * @param message what arrived
   * @param size bytes it counts for
   */
  public override receive(message: unknown, size: number): void {
    this.receivePart(message, size)
    if (this.bursting) return

    this.bursting = true
    setImmediate(this.burstEnd)
  }

  /**
   * Packets thrown away on a full queue or a failed send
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
   * True once connected to a single peer, false for a free-for-all socket
   */
  public get isConnected(): boolean {
    return this.udpTransport.isConnected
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
}
