import { RuntimeBytesHelper } from '../../runtime/bytes/index.ts'
import { ByteBuf } from '../../buffer/index.ts'
import { WebSocketFrame } from '../../codec/websocket/frame/frame/index.ts'
import { DatagramPacket } from '../../udp/packet/index.ts'

/**
 * One read or write as the socket saw it
 */
export type ProbedBytes = {
  /**
   * When it went by, in ms since 1970
   */
  readonly at: number

  /**
   * Whether it came in or went out
   */
  readonly direction: 'in' | 'out'

  /**
   * How many bytes there were
   */
  readonly size: number

  /**
   * The first few of them
   */
  readonly start: Uint8Array
}

/**
 * Remembers the last bytes on a connection
 * @class
 */
export class ByteJournal {
  /**
   * Reads and writes it remembers
   */
  private static readonly most: number = 100

  /**
   * Bytes it keeps of each
   */
  private static readonly length: number = 256

  /**
   * What went by, oldest first
   */
  private readonly entries: ProbedBytes[]

  /**
   * Starts empty
   */
  public constructor() {
    this.entries = []
  }

  /**
   * What went by, newest first
   */
  public get recent(): readonly ProbedBytes[] {
    return this.entries.toReversed()
  }

  /**
   * Writes down a message
   * @param direction whether it came in or went out
   * @param message whatever the head of the pipeline saw
   */
  public add(direction: 'in' | 'out', message: unknown): void {
    const bytes = ByteJournal.bytesOf(message)
    if (bytes === null) return

    if (this.entries.length >= ByteJournal.most) this.entries.shift()
    this.entries.push({
      at: Date.now(),
      direction,
      size: bytes.length,
      start: RuntimeBytesHelper.copyOf(bytes, 0, ByteJournal.length),
    })
  }

  /**
   * Bytes of a message, or null for one without any
   * @param message whatever the head of the pipeline saw
   */
  private static bytesOf(message: unknown): Uint8Array | null {
    if (message instanceof Uint8Array) return message
    if (message instanceof ByteBuf) return message.toUint8Array()
    if (typeof message === 'string') return Buffer.from(message)
    if (message instanceof WebSocketFrame) {
      return message.rawText === null
        ? message.content.toUint8Array()
        : Buffer.from(message.rawText)
    }

    return message instanceof DatagramPacket
      ? message.content.toUint8Array()
      : null
  }
}
