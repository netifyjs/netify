import { RuntimeBytesHelper } from '../../../runtime/bytes/index.ts'
import { ByteBuf } from '../../../buffer/bytes/index.ts'
import type { Outbound } from '../../outbound/contract/index.ts'

/**
 * Keeps each write as its own bytes for a test to read
 * @class
 */
export class EmbeddedOutbound implements Outbound {
  /**
   * Writes waiting for a flush
   */
  private pending: Uint8Array[]

  /**
   * Flushed writes nobody has read yet
   */
  private readonly ready: Uint8Array[]

  /**
   * Room handed out by reserve
   */
  private staging: Uint8Array

  /**
   * Bytes reserved and not yet committed, or -1
   */
  private reserved: number

  /**
   * Bytes flushed so far
   */
  private written: number

  /**
   * Why it stopped taking writes, or null
   */
  private failure: Error | null

  /**
   * Starts empty
   */
  public constructor() {
    this.pending = []
    this.ready = []
    this.staging = new Uint8Array(1024)
    this.reserved = -1
    this.written = 0
    this.failure = null
  }

  /**
   * Writable unless it failed
   */
  public get isWritable(): boolean {
    return this.failure === null
  }

  /**
   * Bytes written and not flushed
   */
  public get pendingBytes(): number {
    let total = 0
    for (const bytes of this.pending) total += bytes.length

    return total
  }

  /**
   * Bytes flushed so far
   */
  public get writtenBytes(): number {
    return this.written
  }

  /**
   * Array that reserved room points into
   */
  public get stagingBuffer(): Uint8Array {
    return this.staging
  }

  /**
   * Flushed writes waiting to be read
   */
  public get unread(): readonly Uint8Array[] {
    return this.ready
  }

  /**
   * The oldest flushed write, or null
   */
  public take(): Uint8Array | null {
    return this.ready.shift() ?? null
  }

  /**
   * Keeps a copy of bytes or a buffer's readable part
   * @param message what the head was given
   */
  public write(message: unknown): void {
    if (this.failure !== null) return
    if (message instanceof ByteBuf) {
      this.pending.push(
        RuntimeBytesHelper.copyOf(
          message.array,
          message.arrayOffset + message.readerIndex,
          message.arrayOffset + message.writerIndex,
        ),
      )
      return
    }

    if (!(message instanceof Uint8Array)) {
      throw new TypeError('Message type is not supported')
    }

    this.pending.push(RuntimeBytesHelper.copyOf(message))
  }

  /**
   * Hands out room at the start of the staging array
   * @param size bytes wanted
   */
  public reserve(size: number): number {
    if (this.failure !== null) return -1
    if (size > this.staging.length) {
      this.staging = new Uint8Array(Math.max(size, 2 * this.staging.length))
    }

    this.reserved = size
    return 0
  }

  /**
   * Keeps what was written into the reserved room
   * @param unused bytes of the room left over
   */
  public commit(unused = 0): void {
    if (this.reserved < 0) return

    this.pending.push(this.staging.slice(0, this.reserved - unused))
    this.reserved = -1
  }

  /**
   * Moves every pending write over to be read
   */
  public flush(): void {
    for (const bytes of this.pending) {
      this.ready.push(bytes)
      this.written += bytes.length
    }

    this.pending = []
  }

  /**
   * Nothing to send
   */
  public send(): void {
    return undefined
  }

  /**
   * Nothing to drain
   */
  public drain(): void {
    return undefined
  }

  /**
   * Settles at once, or fails after the channel closed
   */
  public flushed(): Promise<void> {
    return this.failure === null
      ? Promise.resolve()
      : Promise.reject(this.failure)
  }

  /**
   * Reads don't change anything here
   */
  public reading(): void {
    return undefined
  }

  /**
   * Drops pending writes and refuses later ones
   * @param error why it stopped
   */
  public fail(error: Error): void {
    this.failure ??= error
    this.pending = []
  }
}
