import type { HandlerContext } from '../../../channel/context/index.ts'
import { DatagramChannel } from '../../../udp/channel/index.ts'
import {
  DatagramPacket,
  type PacketAddress,
} from '../../../udp/packet/index.ts'
import { Runtime } from '../../../runtime/index.ts'
import type { CookieJar } from '../../cookie/index.ts'
import { disconnectPacket, writeUint32 } from '../../handshake/index.ts'
import { PacketKind, challengeSize, protocolMagic } from '../../packet/index.ts'
import type { PeerEngine } from '../../peer/index.ts'
import type { SimulateOptions } from '../simulate/index.ts'

/**
 * Outbound packet writer, challenge pool and network simulator for ReliableHandler
 * @class
 */
export class PacketTransport {
  /**
   * Unsent bytes on the socket past which peers hold their packets back
   */
  private static readonly backlogLimit: number = 256 * 1024

  /**
   * Reusable 29-byte challenge packet views kept per server handler
   */
  private static readonly challengePoolSize: number = 256

  /**
   * Active simulation parameters, or null
   */
  private readonly simulate: Required<SimulateOptions> | null

  /**
   * Cached datagram channel for raw writes, or null
   */
  private datagram: DatagramChannel | null

  /**
   * Finished packets waiting to be written
   */
  private readonly outbox: Uint8Array[]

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
   * Sets up outbound packet delivery
   * @param simulate network fault simulation parameters, or null
   */
  public constructor(simulate: Required<SimulateOptions> | null) {
    this.simulate = simulate
    this.datagram = null
    this.outbox = []
    this.challengeViews = null
    this.challengeUsed = 0
    this.challengePending = false
  }

  /**
   * Caches the underlying DatagramChannel if present
   * @param context pipeline slot to inspect
   */
  public attach(context: HandlerContext): void {
    this.datagram =
      context.channel instanceof DatagramChannel ? context.channel : null
  }

  /**
   * Clears the cached DatagramChannel reference
   */
  public detach(): void {
    this.datagram = null
  }

  /**
   * Resets challenge pool tracking state
   */
  public reset(): void {
    this.challengePending = false
    this.challengeUsed = 0
  }

  /**
   * Marks challenge packets as waiting for a batch flush
   */
  public markChallengePending(): void {
    this.challengePending = true
  }

  /**
   * Flushes queued challenge replies at the end of a read burst
   * @param context pipeline slot to flush
   */
  public flushChallenges(context: HandlerContext): void {
    if (!this.challengePending) return

    this.challengePending = false
    context.flush()
  }

  /**
   * Whether earlier sends are still stuck behind the socket
   * @param context pipeline slot the packets leave from
   */
  public isBacked(context: HandlerContext): boolean {
    return context.channel.pendingBytes > PacketTransport.backlogLimit
  }

  /**
   * Packs a peer's packets and writes them, returning whether there were any
   * @param context pipeline slot to reply from
   * @param engine the peer
   * @param now current time in ms
   * @param force send a lone ack if one is owed
   */
  public sendPeer(
    context: HandlerContext,
    engine: PeerEngine,
    now: number,
    force: boolean,
  ): boolean {
    const outbox = this.outbox
    try {
      engine.pack(now, outbox, force)
    } catch (cause) {
      outbox.length = 0
      throw new Error('Packet was not built', { cause })
    }

    if (outbox.length === 0) return false

    for (const bytes of outbox) this.emit(context, bytes, engine.address, true)

    outbox.length = 0
    return true
  }

  /**
   * Writes one packet, through the simulator if it's on
   * @param context pipeline slot to reply from
   * @param bytes the packet
   * @param address where it goes
   * @param owned whether bytes will not be mutated afterwards
   */
  public emit(
    context: HandlerContext,
    bytes: Uint8Array,
    address: PacketAddress,
    owned = false,
  ): void {
    const simulate = this.simulate
    if (simulate === null) {
      this.writePacket(context, bytes, address, owned)
      return
    }

    if (Math.random() < simulate.loss) return

    const copies = Math.random() < simulate.duplicate ? 2 : 1
    for (let copy = 0; copy < copies; copy++) {
      const delay = simulate.latency + Math.random() * simulate.jitter
      if (delay <= 0) {
        this.writePacket(context, bytes, address, owned)
        continue
      }

      setTimeout((): void => {
        if (context.channel.isActive) {
          this.writePacket(context, bytes, address, owned)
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
   * @param owned whether bytes will not be mutated afterwards
   */
  public writePacket(
    context: HandlerContext,
    bytes: Uint8Array,
    address: PacketAddress,
    owned = false,
  ): void {
    if (
      context.writesToSocket &&
      this.datagram?.queueRaw(bytes, address, owned) === true
    ) {
      return
    }

    context.write(new DatagramPacket(bytes, address))
  }

  /**
   * Sends a hang up packet to a peer
   * @param context pipeline slot to reply from
   * @param engine the peer
   */
  public sendDisconnect(context: HandlerContext, engine: PeerEngine): void {
    const bytes = disconnectPacket(engine.session)
    if (engine.cipher === null) {
      this.writePacket(context, bytes, engine.address, true)
      return
    }

    let sealed: Uint8Array
    try {
      sealed = engine.cipher.seal(bytes)
    } catch (cause) {
      context.fireExceptionCaught(
        new Error('Disconnect was not sent', { cause }),
      )
      return
    }

    this.writePacket(context, sealed, engine.address, true)
  }

  /**
   * Builds a challenge packet using a reused scratch slice if safe
   * @param context pipeline slot to reply from
   * @param sender where the client is
   * @param salt the client's handshake number
   * @param issued seconds the cookie was issued at
   * @param cookies cookie issuer for the challenge payload
   */
  public challengeBytes(
    context: HandlerContext,
    sender: PacketAddress,
    salt: number,
    issued: number,
    cookies: CookieJar,
  ): Uint8Array {
    let bytes: Uint8Array | undefined
    if (
      Runtime.current.name === 'bun' &&
      this.simulate === null &&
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
    cookies.issueInto(sender, salt, issued, bytes, 13)
    return bytes
  }

  /**
   * Lazily allocates reusable 29-byte challenge packet views
   */
  private challengePool(): readonly Uint8Array[] {
    if (this.challengeViews !== null) return this.challengeViews

    const count = PacketTransport.challengePoolSize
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
}
