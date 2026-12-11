import type { Channel } from '../../channel/index.ts'
import type { Transport } from '../../channel/transport/index.ts'
import type { DatagramOutbound } from '../outbound/index.ts'
import type { PacketAddress } from '../packet/index.ts'
import type { udp } from 'bun'

/**
 * Bun's UDP socket tagged with whether it's tied to one peer
 */
export type UdpHandle =
  | {
      /**
       * Free to send anywhere, each write needs a recipient
       */
      readonly kind: 'bound'
      /**
       * Bun socket from udpSocket without a connect target
       */
      readonly socket: udp.Socket<'uint8array'>
    }
  | {
      /**
       * Locked to one peer, recipients are ignored
       */
      readonly kind: 'connected'
      /**
       * Bun socket from udpSocket with a connect target
       */
      readonly socket: udp.ConnectedSocket<'uint8array'>
    }

/**
 * Lets a Bun UDP socket sit behind a channel
 * @class
 */
export class DatagramTransport implements Transport {
  /**
   * Socket plus the bound or connected tag
   */
  private readonly handle: UdpHandle

  /**
   * Reused payload, port and host list for sendMany
   */
  private readonly batch: (Uint8Array | number | string)[]

  /**
   * Reused payload list for sendMany on a connected socket
   */
  private readonly frames: Uint8Array[]

  /**
   * Channel that hears about failed packets, or null
   */
  private channel: Channel | null

  /**
   * Outbound side built for this transport, or null
   */
  private side: DatagramOutbound | null

  /**
   * Packets thrown away so far
   */
  private lost: number

  /**
   * Wraps a socket DatagramBootstrap already opened
   * @param handle tagged socket, see UdpHandle
   */
  public constructor(handle: UdpHandle) {
    this.handle = handle
    this.batch = []
    this.frames = []
    this.channel = null
    this.side = null
    this.lost = 0
  }

  /**
   * Whether an error is the port unreachable a closed peer causes
   * @param error what was thrown
   */
  public static isRefused(error: unknown): boolean {
    return (
      error instanceof Error && 'code' in error && error.code === 'ECONNREFUSED'
    )
  }

  /**
   * Raw Bun socket, for things like multicast and TTL
   */
  public get socket(): udp.BaseUDPSocket {
    return this.handle.socket
  }

  /**
   * True if this was opened with a connect target
   */
  public get isConnected(): boolean {
    return this.handle.kind === 'connected'
  }

  /**
   * Empty string unless connected
   */
  public get remoteAddress(): string {
    return this.handle.kind === 'connected'
      ? this.handle.socket.remoteAddress.address
      : ''
  }

  /**
   * Zero unless connected
   */
  public get remotePort(): number {
    return this.handle.kind === 'connected'
      ? this.handle.socket.remoteAddress.port
      : 0
  }

  /**
   * Packets dropped on the way in or out
   */
  public get dropped(): number {
    return this.lost
  }

  /**
   * Outbound side built for this transport, or null
   */
  public get outbound(): DatagramOutbound | null {
    return this.side
  }

  /**
   * Remembers the outbound side the channel built
   * @param outbound the channel's outbound side
   */
  public attach(outbound: DatagramOutbound): void {
    this.side = outbound
  }

  /**
   * Points failure reports at the channel
   * @param channel the channel on top
   */
  public bind(channel: Channel): void {
    this.channel = channel
  }

  /**
   * Counts packets thrown away
   * @param count how many
   */
  public lose(count: number): void {
    this.lost += count
  }

  /**
   * Sends one datagram to the connected peer, full length, 0 if Bun refused or -1 once closed
   * @param bytes one whole datagram
   */
  public write(bytes: Uint8Array): number {
    if (this.handle.socket.closed) return -1

    return this.sendOne(bytes, null) ? bytes.length : 0
  }

  /**
   * Sends queued packets with one system call and says how many went, or -1 once closed
   * @param packets ring buffer of payloads
   * @param recipients ring buffer of targets lined up with packets
   * @param head ring index of the first packet to send
   * @param mask bitmask for wrapping ring indices
   * @param count how many to send
   */
  public sendBatch(
    packets: readonly Uint8Array[],
    recipients: readonly (PacketAddress | null)[],
    head: number,
    mask: number,
    count: number,
  ): number {
    const handle = this.handle
    if (handle.socket.closed) return -1
    if (count === 1) {
      const bytes = packets[head]
      if (bytes === undefined) return 0

      try {
        return this.sendOne(bytes, recipients[head] ?? null) ? 1 : 0
      } catch (cause) {
        this.lose(1)
        this.channel?.failed(new Error('Packet was not sent', { cause }))
        return 1
      }
    }

    let sent: number
    try {
      sent =
        handle.kind === 'connected'
          ? handle.socket.sendMany(this.framesOf(packets, head, mask, count))
          : handle.socket.sendMany(
              this.batchOf(packets, recipients, head, mask, count),
            )
    } catch {
      return this.sendEach(packets, recipients, head, mask, count)
    } finally {
      this.frames.length = 0
      this.batch.length = 0
    }

    if (sent >= count) return sent

    return (
      sent +
      this.sendEach(
        packets,
        recipients,
        (head + sent) & mask,
        mask,
        count - sent,
      )
    )
  }

  /**
   * Same payload to many peers in one system call, bound sockets only
   * @param bytes the same payload goes to everyone
   * @param recipients who gets a copy
   */
  public sendMany(
    bytes: Uint8Array,
    recipients: readonly PacketAddress[],
  ): number {
    const handle = this.handle
    if (handle.kind === 'connected') throw new Error('Socket is connected')
    if (handle.socket.closed) return 0

    const packets = this.batch
    packets.length = 0
    for (const recipient of recipients) {
      packets.push(bytes, recipient.port, recipient.hostname)
    }

    let sent = 0
    try {
      while (sent < recipients.length) {
        sent += DatagramTransport.burst(
          handle.socket,
          sent === 0 ? packets : packets.slice(sent * 3),
        )
        if (sent >= recipients.length) break
        if (!this.sendOne(bytes, recipients[sent] ?? null)) break

        sent += 1
      }
    } finally {
      packets.length = 0
    }

    return sent
  }

  /**
   * Closes the UDP socket outright, there's nothing to flush
   */
  public end(): void {
    this.handle.socket.close()
  }

  /**
   * Bun can't stop a UDP socket reading
   */
  public pause(): boolean {
    return false
  }

  /**
   * Nothing to undo
   */
  public resume(): void {
    return
  }

  /**
   * Sends one batch, or 0
   * @param socket sends from here
   * @param packets payload, port and host triples
   */
  private static burst(
    socket: udp.Socket<'uint8array'>,
    packets: (Uint8Array | number | string)[],
  ): number {
    try {
      return socket.sendMany(packets)
    } catch (cause) {
      if (DatagramTransport.isRefused(cause)) return 0
      throw new Error('Packet was not sent', { cause })
    }
  }

  /**
   * Payloads for a connected socket's sendMany
   * @param packets ring buffer of payloads
   * @param head first ring index
   * @param mask bitmask for wrapping ring indices
   * @param count how many
   */
  private framesOf(
    packets: readonly Uint8Array[],
    head: number,
    mask: number,
    count: number,
  ): readonly Uint8Array[] {
    if (head === 0 && count === packets.length) return packets

    const frames = this.frames
    frames.length = count
    let slot = head
    for (let index = 0; index < count; index++) {
      const bytes = packets[slot]
      if (bytes === undefined) {
        frames.length = index
        break
      }

      frames[index] = bytes
      slot = (slot + 1) & mask
    }

    return frames
  }

  /**
   * Payload, port and host triples for a bound socket's sendMany
   * @param packets ring buffer of payloads
   * @param recipients ring buffer of targets lined up with packets
   * @param head first ring index
   * @param mask bitmask for wrapping ring indices
   * @param count how many
   */
  private batchOf(
    packets: readonly Uint8Array[],
    recipients: readonly (PacketAddress | null)[],
    head: number,
    mask: number,
    count: number,
  ): (Uint8Array | number | string)[] {
    const batch = this.batch
    batch.length = count * 3
    let slot = head
    let cursor = 0
    for (let index = 0; index < count; index++) {
      const bytes = packets[slot]
      const recipient = recipients[slot] ?? null
      if (bytes === undefined || recipient === null) {
        throw new Error('Recipient is missing')
      }

      batch[cursor] = bytes
      batch[cursor + 1] = recipient.port
      batch[cursor + 2] = recipient.hostname
      cursor += 3
      slot = (slot + 1) & mask
    }

    return batch
  }

  /**
   * Sends packets one by one and says how many are done with, stopping where Bun pushes back
   * @param packets ring buffer of payloads
   * @param recipients ring buffer of targets lined up with packets
   * @param head first ring index
   * @param mask bitmask for wrapping ring indices
   * @param count how many
   */
  private sendEach(
    packets: readonly Uint8Array[],
    recipients: readonly (PacketAddress | null)[],
    head: number,
    mask: number,
    count: number,
  ): number {
    let done = 0
    let slot = head
    while (done < count) {
      const bytes = packets[slot]
      if (bytes === undefined) break

      try {
        if (!this.sendOne(bytes, recipients[slot] ?? null)) return done
      } catch (cause) {
        this.lose(1)
        this.channel?.failed(new Error('Packet was not sent', { cause }))
      }

      done += 1
      slot = (slot + 1) & mask
    }

    return done
  }

  /**
   * Sends one packet, false if Bun pushed back, a refused port counts as sent
   * @param bytes one whole datagram
   * @param recipient target for bound sockets
   */
  private sendOne(bytes: Uint8Array, recipient: PacketAddress | null): boolean {
    const handle = this.handle
    try {
      if (handle.kind === 'connected') return handle.socket.send(bytes)
      if (recipient === null) throw new Error('Recipient is missing')

      return handle.socket.send(bytes, recipient.port, recipient.hostname)
    } catch (cause) {
      if (DatagramTransport.isRefused(cause)) return true
      throw cause
    }
  }
}
