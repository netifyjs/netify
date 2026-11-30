import { ByteBuf } from '../../buffer/index.ts'

/**
 * Either end of a UDP packet
 */
export type PacketAddress = {
  /**
   * Host name or IP
   */
  readonly hostname: string

  /**
   * UDP port number
   */
  readonly port: number
}

/**
 * One UDP packet plus who sent it and where it's headed
 * @class
 */
export class DatagramPacket {
  /**
   * Payload bytes
   */
  public readonly content: ByteBuf

  /**
   * Destination, null means send to whoever we're connected to
   */
  public readonly recipient: PacketAddress | null

  /**
   * Filled in for packets we received, null on ones we build
   */
  public readonly sender: PacketAddress | null

  /**
   * Strings and raw bytes get wrapped in a ByteBuf for you
   * @param content payload in whatever form is handy
   * @param recipient destination, or null for the connected peer
   * @param sender origin, usually only set on incoming packets
   */
  public constructor(
    content: ByteBuf | Uint8Array | string,
    recipient: PacketAddress | null = null,
    sender: PacketAddress | null = null,
  ) {
    this.content = DatagramPacket.bufferOf(content)
    this.recipient = recipient
    this.sender = sender
  }

  /**
   * Passes ByteBufs through, encodes strings and wraps bytes without copying
   * @param content payload in any accepted form
   */
  private static bufferOf(content: ByteBuf | Uint8Array | string): ByteBuf {
    if (content instanceof ByteBuf) return content
    if (typeof content === 'string') return ByteBuf.fromString(content)

    return ByteBuf.wrap(content)
  }

  /**
   * Handy for echo-style servers, sends back to whoever sent this
   * @param content what to send back
   */
  public reply(content: ByteBuf | Uint8Array | string): DatagramPacket {
    return new DatagramPacket(content, this.sender)
  }
}
