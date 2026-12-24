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
   * Most bytes copied out in one go
   */
  private static readonly chunkLimit: number = 256 * 1024

  /**
   * Most bytes handled before other work gets a turn
   */
  private static readonly turnLimit: number = 1024 * 1024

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
   * Start of a record with more to come, or null
   */
  private rest: ByteBuf | null

  /**
   * @param ring shared memory the other thread writes to
   * @param receive handles each record
   * @param failed hears about records that couldn't be handled
   * @param knock wakes the other thread
   */
  public constructor(
    ring: ThreadRing,
    receive: ThreadReceiver,
    failed: (error: unknown) => void,
    knock: () => void,
  ) {
    this.ring = ring
    this.receive = receive
    this.failed = failed
    this.knock = knock
    this.rest = null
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
    let done = 0
    while (done < ThreadInbox.turnLimit) {
      const chunk = this.ring.read(ThreadInbox.chunkLimit)
      if (chunk === null) break

      done += chunk.length
      if (this.ring.feed()) this.knock()
      this.read(chunk)
    }

    return done > 0
  }

  /**
   * Handles each whole record in a chunk
   * @param chunk bytes from the shared memory
   */
  private read(chunk: Uint8Array): void {
    const { rest } = this
    const batch = rest?.writeBytes(chunk) ?? ByteBuf.wrap(chunk)
    const first = batch.readerIndex
    this.rest = null

    while (batch.readableBytes >= ThreadOutbox.headerBytes) {
      const size = batch.getUint32(batch.readerIndex + 5)
      if (batch.readableBytes < ThreadOutbox.headerBytes + size) break

      this.handle(batch, size)
    }

    if (batch.readableBytes === 0) return

    const isWhole = rest !== null && batch.readerIndex === first
    this.rest = isWhole ? rest : ThreadInbox.keep(batch)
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
      this.failed(error)
    }

    batch.readerIndex = next
  }

  /**
   * Copies the start of a record into room for all of it
   * @param batch positioned at its header
   */
  private static keep(batch: ByteBuf): ByteBuf {
    const size =
      batch.readableBytes < ThreadOutbox.headerBytes
        ? 0
        : batch.getUint32(batch.readerIndex + 5)

    return ByteBuf.allocate(
      Math.max(1024, ThreadOutbox.headerBytes + size),
      ThreadOutbox.maxCapacity,
    ).writeBytes(batch)
  }
}
