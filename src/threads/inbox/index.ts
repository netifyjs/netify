import { ByteBuf } from '../../buffer/index.ts'
import { ThreadOutbox } from '../outbox/index.ts'
import type { ThreadRing } from '../ring/index.ts'

/**
 * Handles one record, the batch is positioned at its content
 */
export type ThreadReceiver = (
  kind: number,
  id: number,
  size: number,
  batch: ByteBuf,
) => void

/**
 * Reads records from another thread
 * @class
 */
export class ThreadInbox {
  /**
   * Most bytes copied out in one go, longer records get memory of their own
   */
  public static readonly chunkLimit: number = 256 * 1024

  /**
   * Most bytes handled before other work gets a turn
   */
  private static readonly turnLimit: number = 1024 * 1024

  /**
   * Room for a whole turn and what's left of the one before
   */
  private static readonly capacity: number =
    ThreadInbox.turnLimit + ThreadInbox.chunkLimit * 2

  /**
   * Shared memory the other thread writes to
   */
  private readonly ring: ThreadRing

  /**
   * Handles each record
   */
  private readonly receive: ThreadReceiver

  /**
   * Hears about records that couldn't be handled
   */
  private readonly failed: (error: unknown) => void

  /**
   * Wakes the other thread
   */
  private readonly knock: () => void

  /**
   * Hears that a turn's bytes are about to be reused, or null
   */
  private readonly reclaim: (() => void) | null

  /**
   * Bytes copied out of the shared memory
   */
  private batch: ByteBuf

  /**
   * Record too big for a batch that's still arriving, or null
   */
  private big: ByteBuf | null

  /**
   * @param ring shared memory the other thread writes to
   * @param receive handles each record
   * @param failed hears about records that couldn't be handled
   * @param knock wakes the other thread
   * @param reclaim hears that a turn's bytes are about to be reused, or null
   */
  public constructor(
    ring: ThreadRing,
    receive: ThreadReceiver,
    failed: (error: unknown) => void,
    knock: () => void,
    reclaim: (() => void) | null = null,
  ) {
    this.ring = ring
    this.receive = receive
    this.failed = failed
    this.knock = knock
    this.reclaim = reclaim
    this.batch = ByteBuf.wrap(
      new Uint8Array(reclaim === null ? 0 : ThreadInbox.capacity),
    ).clear()
    this.big = null
  }

  /**
   * Whether there's nothing to read
   */
  public get isEmpty(): boolean {
    return this.ring.size === 0
  }

  /**
   * Tells the other thread whether it needs to knock
   * @param asleep whether this side stopped looking
   */
  public sleep(asleep: boolean): void {
    this.ring.rest(asleep)
  }

  /**
   * Handles what's waiting, false if there was nothing
   */
  public drain(): boolean {
    if (this.reclaim !== null) this.rewind()

    let done = 0
    while (done < ThreadInbox.turnLimit) {
      const count = this.big === null ? this.fill() : this.grow(this.big)
      if (count === 0) break

      done += count
      if (this.ring.feed()) this.knock()
      if (this.big === null) this.read()
      else this.finish(this.big)
    }

    if (done > 0) this.reclaim?.()
    return done > 0
  }

  /**
   * Moves what's left of the last turn to the front
   */
  private rewind(): void {
    const { batch } = this
    const left = batch.readableBytes
    if (left > 0) {
      const from = batch.arrayOffset + batch.readerIndex
      batch.array.copyWithin(0, from, from + left)
    }

    batch.clear()
    batch.writerIndex = left
  }

  /**
   * Copies a chunk out behind what's left of the last one
   */
  private fill(): number {
    const count = Math.min(this.ring.size, ThreadInbox.chunkLimit)
    if (count === 0) return 0

    if (this.reclaim === null) this.renew(count)

    const { batch } = this
    this.ring.read(batch.array, batch.arrayOffset + batch.writerIndex, count)
    batch.writerIndex += count
    return count
  }

  /**
   * Starts a fresh batch with what's left of the last one
   * @param count bytes to leave room for
   */
  private renew(count: number): void {
    const { batch } = this
    const left = batch.readableBytes
    const from = batch.arrayOffset + batch.readerIndex
    const next = new Uint8Array(left + count)
    if (left > 0) next.set(batch.array.subarray(from, from + left))

    this.batch = ByteBuf.wrap(next).clear()
    this.batch.writerIndex = left
  }

  /**
   * Copies out more of a big record
   * @param big what arrived so far
   */
  private grow(big: ByteBuf): number {
    const count = this.ring.read(
      big.array,
      big.writerIndex,
      Math.min(ThreadInbox.chunkLimit, big.writableBytes),
    )

    big.writerIndex += count
    return count
  }

  /**
   * Handles each whole record in the batch
   */
  private read(): void {
    const { batch } = this
    while (batch.readableBytes >= ThreadOutbox.headerBytes) {
      const size = batch.getUint32(batch.readerIndex + 5)
      const total = ThreadOutbox.headerBytes + size
      if (batch.readableBytes < total) {
        if (total > ThreadInbox.chunkLimit) this.start(total)
        return
      }

      this.handle(batch, size)
    }
  }

  /**
   * Makes room for all of a big record
   * @param total its size with the header
   */
  private start(total: number): void {
    const { batch } = this

    this.big = ByteBuf.allocate(total, total).writeBytes(batch)
    batch.readerIndex = batch.writerIndex
  }

  /**
   * Handles a big record once all of it is there
   * @param big what arrived so far
   */
  private finish(big: ByteBuf): void {
    if (big.writableBytes > 0) return

    this.big = null
    this.handle(big, big.readableBytes - ThreadOutbox.headerBytes)
  }

  /**
   * Handles one record
   * @param batch positioned at its header
   * @param size bytes of content
   */
  private handle(batch: ByteBuf, size: number): void {
    const { array, readerIndex } = batch
    const start = batch.arrayOffset + readerIndex
    const kind = array[start] ?? 0
    const id =
      (((array[start + 1] ?? 0) << 24) |
        ((array[start + 2] ?? 0) << 16) |
        ((array[start + 3] ?? 0) << 8) |
        (array[start + 4] ?? 0)) >>>
      0
    const next = readerIndex + ThreadOutbox.headerBytes + size

    batch.readerIndex = readerIndex + ThreadOutbox.headerBytes
    try {
      this.receive(kind, id, size, batch)
    } catch (error) {
      this.report(error)
    }

    batch.readerIndex = next
  }

  /**
   * Passes an error on, or throws it later if nobody can take it
   * @param error what went wrong
   */
  private report(error: unknown): void {
    try {
      this.failed(error)
    } catch (failure) {
      queueMicrotask((): void => {
        throw failure
      })
    }
  }
}
