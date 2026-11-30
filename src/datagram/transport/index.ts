import type {
  OutgoingDatagram,
  Transport,
} from '../../channel/transport/index.ts'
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
   * Always true here
   */
  public readonly datagram: boolean

  /**
   * Socket plus the bound or connected tag
   */
  private readonly handle: UdpHandle

  /**
   * Reused argument list for sendMany
   */
  private readonly batch: (Uint8Array | number | string)[]

  /**
   * Reused list for sendMany on a connected socket
   */
  private readonly frames: Uint8Array[]

  /**
   * Wraps a socket DatagramBootstrap already opened
   * @param handle tagged socket, see UdpHandle
   */
  public constructor(handle: UdpHandle) {
    this.handle = handle
    this.datagram = true
    this.batch = []
    this.frames = []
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
   * Full length on success, 0 if Bun refused, -1 once closed
   * @param bytes one whole datagram
   * @param recipient required on a bound socket, ignored on a connected one
   */
  public write(bytes: Uint8Array, recipient: PacketAddress | null): number {
    if (this.handle.socket.closed) return -1

    const sent = this.send(bytes, recipient)
    return sent ? bytes.length : 0
  }

  /**
   * Sends many packets with one system call
   * @param packets what to send, in order
   */
  public writeBatch(packets: readonly OutgoingDatagram[]): number {
    const handle = this.handle
    if (handle.socket.closed) return -1

    try {
      if (handle.kind === 'connected') {
        const frames = this.frames
        frames.length = 0
        for (const packet of packets) frames.push(packet.bytes)
        return this.finish(handle.socket.sendMany(frames), packets)
      }

      const batch = this.batch
      batch.length = 0
      for (const packet of packets) {
        const recipient = packet.recipient
        if (recipient === null) throw new Error('Recipient is missing')
        batch.push(packet.bytes, recipient.port, recipient.hostname)
      }

      return this.finish(handle.socket.sendMany(batch), packets)
    } catch (cause) {
      if (!DatagramTransport.isRefused(cause)) throw cause
      return this.writeEach(packets)
    }
  }

  /**
   * Retries what a short batch left behind, a refused port cuts a batch short too
   * @param sent how many the batch got out
   * @param packets the whole batch
   */
  private finish(sent: number, packets: readonly OutgoingDatagram[]): number {
    if (sent >= packets.length) return sent

    return sent + this.writeEach(packets.slice(sent))
  }

  /**
   * Sends packets one by one, used when a batch hits a refused port
   * @param packets what to send, in order
   */
  private writeEach(packets: readonly OutgoingDatagram[]): number {
    let sent = 0
    for (const packet of packets) {
      if (!this.send(packet.bytes, packet.recipient)) return sent
      sent += 1
    }

    return sent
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
   * Broadcast-style send in a single syscall, bound sockets only
   * @param bytes the same payload goes to everyone
   * @param recipients who gets a copy
   */
  public sendMany(
    bytes: Uint8Array,
    recipients: readonly PacketAddress[],
  ): number {
    if (this.handle.kind === 'connected') {
      throw new Error('Socket is connected')
    }

    if (this.handle.socket.closed) return 0

    const packets: (Uint8Array | number | string)[] = []
    for (const recipient of recipients) {
      packets.push(bytes, recipient.port, recipient.hostname)
    }

    const socket = this.handle.socket
    let sent = 0
    while (sent < recipients.length) {
      sent += DatagramTransport.burst(
        socket,
        sent === 0 ? packets : packets.slice(sent * 3),
      )
      if (sent >= recipients.length) break
      if (!this.send(bytes, recipients[sent] ?? null)) break
      sent += 1
    }

    return sent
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
      throw cause
    }
  }

  /**
   * Closes the UDP socket outright, there's nothing to flush
   */
  public end(): void {
    this.handle.socket.close()
  }

  /**
   * No-op, Bun can't pause a UDP socket
   */
  public pause(): void {
    return
  }

  /**
   * No-op to match pause
   */
  public resume(): void {
    return
  }

  /**
   * Picks the right Bun send overload and throws if a bound socket has no target
   * @param bytes one whole datagram
   * @param recipient target for bound sockets
   */
  private send(bytes: Uint8Array, recipient: PacketAddress | null): boolean {
    if (this.handle.kind === 'connected') return this.handle.socket.send(bytes)
    if (recipient === null) throw new Error('Recipient is missing')

    try {
      return this.handle.socket.send(bytes, recipient.port, recipient.hostname)
    } catch (cause) {
      if (DatagramTransport.isRefused(cause)) return true
      throw cause
    }
  }
}
