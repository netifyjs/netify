import { ByteBuf } from '../../buffer/index.ts'
import { ThreadKind } from '../kind/index.ts'
import type { ThreadPace } from '../pace/index.ts'
import type { ThreadRing } from '../ring/index.ts'

/**
 * Collects records for another thread and hands them over in batches
 * @class
 */
export class ThreadOutbox {
  /**
   * Bytes in a record's header
   */
  public static readonly headerBytes: number = 9

  /**
   * Batch size that's handed over straight away
   */
  private static readonly batchLimit: number = 16 * 1024

  /**
   * Room a batch starts with
   */
  private static readonly minCapacity: number = 64 * 1024

  /**
   * Largest batch
   */
  public static readonly maxCapacity: number = 1024 * 1024 * 1024

  /**
   * Waiting bytes that count as full
   */
  public static readonly limit: number = 4 * 1024 * 1024

  /**
   * Shared memory the other thread reads from
   */
  private readonly ring: ThreadRing

  /**
   * Wakes the other thread
   */
  private readonly knock: () => void

  /**
   * Books a flush for later this turn
   */
  private readonly schedule: (flush: () => void) => void

  /**
   * Hears about room after it was full
   */
  private readonly roomy: () => void

  /**
   * Counts records, or null
   */
  private readonly pace: ThreadPace | null

  /**
   * Hands over what's collected
   */
  private readonly flusher: () => void

  /**
   * Records that haven't gone out
   */
  private batch: ByteBuf

  /**
   * Where the open record's content starts, or 0
   */
  private start: number

  /**
   * Whether a flush is booked
   */
  private booked: boolean

  /**
   * Whether it filled up and hasn't emptied enough since
   */
  private full: boolean

  /**
   * @param ring shared memory the other thread reads from
   * @param knock wakes the other thread
   * @param schedule books a flush for later this turn
   * @param roomy hears about room after it was full
   * @param pace counts records, or null
   */
  public constructor(
    ring: ThreadRing,
    knock: () => void,
    schedule: (flush: () => void) => void,
    roomy: () => void,
    pace: ThreadPace | null = null,
  ) {
    this.ring = ring
    this.knock = knock
    this.schedule = schedule
    this.roomy = roomy
    this.pace = pace
    this.flusher = (): void => {
      this.booked = false
      this.push()
    }
    this.batch = ThreadOutbox.room()
    this.start = 0
    this.booked = false
    this.full = false
  }

  /**
   * Whether the other thread is too far behind
   */
  public get isFull(): boolean {
    return this.full
  }

  /**
   * Bytes the other thread hasn't read
   */
  public get backlog(): number {
    return this.batch.readableBytes + this.ring.size
  }

  /**
   * Adds a record with nothing in it
   * @param kind what it means
   * @param id socket or request it's about
   */
  public signal(kind: number, id: number): void {
    this.open(kind, id, 0)
    this.close()
  }

  /**
   * Adds a record with a number
   * @param kind what it means
   * @param id socket or request it's about
   * @param value the number
   */
  public count(kind: number, id: number, value: number): void {
    this.open(kind, id, 4).writeUint32(value)
    this.close()
  }

  /**
   * Adds a record with bytes
   * @param kind what it means
   * @param id socket or request it's about
   * @param bytes copied into the batch
   */
  public bytes(kind: number, id: number, bytes: Uint8Array): void {
    this.open(kind, id, bytes.length).writeBytes(bytes)
    this.close()
  }

  /**
   * Adds a record holding part of an array
   * @param kind what the record is
   * @param id whose it is
   * @param source where the bytes are
   * @param start first byte to take
   * @param size how many to take
   */
  public range(
    kind: number,
    id: number,
    source: Uint8Array,
    start: number,
    size: number,
  ): void {
    const batch = this.open(kind, id, size)
    const end = batch.writerIndex

    ByteBuf.copyBytes(source, start, batch.array, batch.arrayOffset + end, size)
    batch.writerIndex = end + size
    this.close()
  }

  /**
   * Adds a record with text and hands back its UTF-8 size
   * @param kind what it means
   * @param id socket or request it's about
   * @param text encoded into the batch
   */
  public text(kind: number, id: number, text: string): number {
    const size = this.begin(kind, id).writeString(text)

    this.commit()
    return size
  }

  /**
   * Adds a close with its status and reason
   * @param id the socket
   * @param code RFC 6455 status
   * @param reason close reason
   */
  public closing(id: number, code: number, reason: string): void {
    this.begin(ThreadKind.close, id).writeUint16(code).writeString(reason)
    this.commit()
  }

  /**
   * Starts a record of any size, commit() ends it
   * @param kind what it means
   * @param id socket or request it's about
   */
  public begin(kind: number, id: number): ByteBuf {
    const batch = this.open(kind, id, 0)
    this.start = batch.writerIndex

    return batch
  }

  /**
   * Ends the record begin() started
   */
  public commit(): void {
    const { batch, start } = this
    batch.setUint32(start - 4, batch.writerIndex - start)

    this.start = 0
    this.close()
  }

  /**
   * Hands over as much as fits
   */
  public push(): void {
    if (this.start !== 0) this.undo()

    const { batch } = this
    if (batch.readableBytes === 0) return

    let moved = this.move()
    if (batch.readableBytes > 0) {
      this.ring.starve()
      moved += this.move()
    }

    if (moved > 0 && this.ring.rouse()) this.knock()
    this.tidy()
  }

  /**
   * Copies what fits into the shared memory
   */
  private move(): number {
    const { batch } = this
    const from = batch.arrayOffset + batch.readerIndex
    const moved = this.ring.write(batch.array, from, from + batch.readableBytes)

    batch.readerIndex += moved
    return moved
  }

  /**
   * Reuses the batch's room and notes whether it's full
   */
  private tidy(): void {
    const { batch } = this
    const left = batch.readableBytes

    if (left === 0) {
      if (batch.capacity > ThreadOutbox.limit) this.batch = ThreadOutbox.room()
      else batch.clear()
    } else if (batch.readerIndex > batch.capacity >>> 1) {
      batch.discardReadBytes()
    }

    if (left >= ThreadOutbox.limit) {
      this.full = true
    } else if (this.full && left <= ThreadOutbox.limit / 4) {
      this.full = false
      this.roomy()
    }
  }

  /**
   * An empty batch
   */
  private static room(): ByteBuf {
    return ByteBuf.allocate(ThreadOutbox.minCapacity, ThreadOutbox.maxCapacity)
  }

  /**
   * Takes back a record that was never finished
   */
  private undo(): void {
    this.batch.writerIndex = this.start - ThreadOutbox.headerBytes
    this.start = 0
  }

  /**
   * Starts a record
   * @param kind what it means
   * @param id socket or request it's about
   * @param size bytes that follow
   */
  private open(kind: number, id: number, size: number): ByteBuf {
    if (this.start !== 0) this.undo()

    const batch = this.batch.ensureWritable(ThreadOutbox.headerBytes + size)
    const { array } = batch
    const start = batch.arrayOffset + batch.writerIndex

    array[start] = kind
    array[start + 1] = id >>> 24
    array[start + 2] = id >>> 16
    array[start + 3] = id >>> 8
    array[start + 4] = id
    array[start + 5] = size >>> 24
    array[start + 6] = size >>> 16
    array[start + 7] = size >>> 8
    array[start + 8] = size
    batch.writerIndex += ThreadOutbox.headerBytes
    return batch
  }

  /**
   * Ends a record and books a flush
   */
  private close(): void {
    this.pace?.note()
    if (this.batch.readableBytes >= ThreadOutbox.batchLimit) {
      this.push()
      return
    }

    if (this.booked) return

    this.booked = true
    this.schedule(this.flusher)
  }
}
