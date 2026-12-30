import { RuntimeBytesHelper } from '../../../runtime/bytes/index.ts'
import type { Outbound } from '../../../channel/outbound/contract/index.ts'
import type { ByteJournal } from '../../journal/index.ts'

/**
 * Writes down what goes out and passes it on
 * @class
 */
export class OutboundTap implements Outbound {
  /**
   * Outbound side it sits in front of
   */
  public inner: Outbound

  /**
   * Where it writes, or null once it's done
   */
  private journal: ByteJournal | null

  /**
   * Start of the reserved room
   */
  private start: number

  /**
   * Size of the reserved room
   */
  private size: number

  /**
   * @param inner outbound side it sits in front of
   * @param journal where it writes
   */
  public constructor(inner: Outbound, journal: ByteJournal) {
    this.inner = inner
    this.journal = journal
    this.start = 0
    this.size = 0
  }

  /**
   * Stops writing down
   */
  public end(): void {
    this.journal = null
  }

  /**
   * Takes it out of a chain of taps and says what's left
   * @param outermost first one in the chain
   */
  public unlink(outermost: Outbound): Outbound {
    if (outermost === this) return this.inner

    let tap = outermost
    while (tap instanceof OutboundTap) {
      if (tap.inner === this) {
        tap.inner = this.inner
        break
      }

      tap = tap.inner
    }

    return outermost
  }

  /**
   * Whether it's below the high water mark
   */
  public get isWritable(): boolean {
    return this.inner.isWritable
  }

  /**
   * Bytes waiting to go out
   */
  public get pendingBytes(): number {
    return this.inner.pendingBytes
  }

  /**
   * Bytes the socket has taken so far
   */
  public get writtenBytes(): number {
    return this.inner.writtenBytes
  }

  /**
   * Array that reserved room points into
   */
  public get stagingBuffer(): Uint8Array {
    return this.inner.stagingBuffer
  }

  /**
   * Writes a message down and queues it
   * @param message what the head was given
   */
  public write(message: unknown): void {
    this.journal?.add('out', message)
    this.inner.write(message)
  }

  /**
   * Writes borrowed bytes down and queues them
   * @param source array the bytes live in
   * @param start where they begin
   * @param length how many there are
   */
  public writeBorrowedRange(
    source: Uint8Array,
    start: number,
    length: number,
  ): void {
    const bytes = source.subarray(start, start + length)
    this.journal?.add('out', bytes)
    if (this.inner.writeBorrowedRange === undefined) {
      this.inner.write(RuntimeBytesHelper.copyOf(bytes))
      return
    }

    this.inner.writeBorrowedRange(source, start, length)
  }

  /**
   * Writes shared bytes down and queues them
   * @param bytes shared frame bytes
   */
  public writeShared(bytes: Uint8Array): void {
    this.journal?.add('out', bytes)
    if (this.inner.writeShared === undefined) this.inner.write(bytes)
    else this.inner.writeShared(bytes)
  }

  /**
   * Makes room to write into and says where it starts, or -1
   * @param size bytes wanted
   */
  public reserve(size: number): number {
    this.start = this.inner.reserve(size)
    this.size = size
    return this.start
  }

  /**
   * Writes down and queues what's in the reserved room
   * @param unused bytes of the room left over
   */
  public commit(unused = 0): void {
    const end = this.start + this.size - unused
    if (end > this.start) {
      this.journal?.add('out', this.stagingBuffer.subarray(this.start, end))
    }

    this.inner.commit(unused)
  }

  /**
   * Asks for everything queued to go out
   */
  public flush(): void {
    this.inner.flush()
  }

  /**
   * Sends right away what a flush asked for
   */
  public send(): void {
    this.inner.send()
  }

  /**
   * Carries on after the socket emptied
   */
  public drain(): void {
    this.inner.drain()
  }

  /**
   * Settles once everything queued so far is out
   */
  public flushed(): Promise<void> {
    return this.inner.flushed()
  }

  /**
   * Notes the channel's own read starting or ending
   * @param reading whether it's inside a read
   */
  public reading(reading: boolean): void {
    this.inner.reading(reading)
  }

  /**
   * Drops everything waiting and refuses later writes
   * @param error why it stopped
   */
  public fail(error: Error): void {
    this.inner.fail(error)
  }
}
