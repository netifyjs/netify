import type { ByteBuf } from '../../buffer/index.ts'
import type { Outbound, OutboundLimits } from '../../channel/outbound/index.ts'
import type { RuntimeWorkerChannel } from '../../runtime/types/index.ts'
import type { ThreadAnswer } from '../answer/index.ts'
import type { ThreadClient, ThreadReadable } from '../client/index.ts'
import { ThreadError } from '../error/index.ts'
import { ThreadInbox } from '../inbox/index.ts'
import { ThreadKind } from '../kind/index.ts'
import { ThreadLine } from '../line/index.ts'
import { ThreadOutbox } from '../outbox/index.ts'
import { ThreadMeter } from '../meter/index.ts'
import { ThreadPace } from '../pace/index.ts'
import { ThreadPeer } from '../peer/index.ts'
import { ThreadRing } from '../ring/index.ts'
import type { ThreadSetup } from '../setup/index.ts'
import type { ThreadStart } from '../start/index.ts'

/**
 * Holds sockets for a server on the main thread
 * @class
 */
export abstract class ThreadHost<Setup extends ThreadSetup = ThreadSetup> {
  /**
   * Records on their way to the main thread
   */
  protected readonly outbox: ThreadOutbox

  /**
   * Way to the main thread
   */
  private readonly channel: RuntimeWorkerChannel

  /**
   * Shared memory with the main thread
   */
  private readonly line: ThreadLine

  /**
   * Last id it gave out
   */
  private lastId: number

  /**
   * Settles once the last setup is in place
   */
  private ready: Promise<void>

  /**
   * Clients held back while the main thread catches up
   */
  private readonly held: Set<ThreadClient<ThreadReadable>>

  /**
   * Clients whose queues borrow bytes of the running batch
   */
  private readonly lent: ThreadClient<ThreadReadable>[]

  /**
   * @param channel way to the main thread
   * @param start shared memory to use
   * @param isBorrowing whether its clients give bytes back after each batch
   */
  protected constructor(
    channel: RuntimeWorkerChannel,
    start: ThreadStart,
    isBorrowing: boolean,
  ) {
    const knock = (): void => {
      channel.postMessage(0)
    }

    const pace = new ThreadPace()
    const meter = new ThreadMeter()

    this.channel = channel
    this.lastId = 0
    this.ready = Promise.resolve()
    this.held = new Set<ThreadClient<ThreadReadable>>()
    this.lent = []
    this.outbox = new ThreadOutbox(
      new ThreadRing(start.outgoing),
      knock,
      (flush: () => void): void => {
        if (pace.isBusy) setImmediate(flush)
        else queueMicrotask(flush)
      },
      (): void => {
        this.roomy()
      },
      pace,
    )
    this.line = new ThreadLine(
      new ThreadInbox(
        new ThreadRing(start.incoming),
        (kind: number, id: number, size: number, batch: ByteBuf): void => {
          if (kind === ThreadKind.load) this.measured(meter.read())
          else this.receive(kind, id, size, batch)
        },
        (error: unknown): void => {
          this.fault(error)
        },
        knock,
        isBorrowing
          ? (): void => {
              this.reclaim()
            }
          : null,
      ),
      this.outbox,
    )
  }

  /**
   * Handles a message from the main thread
   * @param message a knock or a setup
   */
  public handle(message: unknown): void {
    if (message === 0) {
      this.line.woken()
      return
    }

    this.ready = this.ready
      .then((): Promise<void> => this.listen(message as Setup))
      .catch((error: unknown): void => {
        this.report('refused', error)
      })
  }

  /**
   * Reports an error that didn't stop anything
   * @param error what went wrong
   */
  public fault(error: unknown): void {
    this.report('fault', error)
  }

  /**
   * Starts listening, or swaps certificates
   * @param setup address, certificates and limits
   */
  protected abstract listen(setup: Setup): Promise<void>

  /**
   * Handles one record
   * @param kind what it means
   * @param id socket or request it's about
   * @param size bytes that follow
   * @param batch positioned at those bytes
   */
  protected abstract receive(
    kind: number,
    id: number,
    size: number,
    batch: ByteBuf,
  ): void

  /**
   * Says that it's listening
   * @param hostname bound interface
   * @param port bound port
   */
  protected confirm(hostname: string, port: number): void {
    this.answer({ kind: 'listening', hostname, port })
  }

  /**
   * Next free id, starting over once 32 bits run out
   * @param taken ids in use
   */
  protected claim(taken: ReadonlyMap<number, unknown>): number {
    do {
      this.lastId = (this.lastId + 1) >>> 0
    } while (this.lastId === 0 || taken.has(this.lastId))

    return this.lastId
  }

  /**
   * Answers a check once a client's queue is out
   * @param id the client
   * @param outbound its queue
   */
  protected check(id: number, outbound: Outbound): void {
    outbound.flushed().then(
      (): void => {
        this.outbox.signal(ThreadKind.check, id)
      },
      (): void => undefined,
    )
  }

  /**
   * Lets a client's queue borrow bytes until the batch is through
   * @param client the client
   */
  protected lend(client: ThreadClient<ThreadReadable>): void {
    if (client.isBorrowing) return

    client.isBorrowing = true
    client.outbound.reading(true)
    this.lent.push(client)
  }

  /**
   * Has every queue send or copy what it borrowed
   */
  private reclaim(): void {
    const { lent } = this
    if (lent.length === 0) return

    for (const client of lent) {
      client.isBorrowing = false
      client.outbound.reading(false)
    }

    lent.length = 0
  }

  /**
   * Stops reading from a client if the main thread is behind
   * @param client the client
   */
  protected restrain(client: ThreadClient<ThreadReadable>): void {
    if (!this.outbox.isFull || this.held.has(client)) return

    this.held.add(client)
    client.hold()
  }

  /**
   * Forgets a client that closed
   * @param client the client
   */
  protected drop(client: ThreadClient<ThreadReadable>): void {
    this.held.delete(client)
  }

  /**
   * Reads from every held client again
   */
  protected roomy(): void {
    for (const client of this.held) client.release()
    this.held.clear()
  }

  /**
   * Limits for a socket whose channel already waits on the main thread
   * @param setup what the channel may queue
   */
  protected static limits(setup: ThreadSetup): OutboundLimits {
    const room =
      setup.maxPendingBytes + ThreadPeer.windowOf(setup.maxPendingBytes) * 3

    return {
      /**
       * Only a full socket counts as backed up
       */
      highWaterMark: room,
      /**
       * Same as the high one
       */
      lowWaterMark: room,
      /**
       * What a channel may queue plus what can be on its way
       */
      maxPendingBytes: room,
      /**
       * The main thread already waited
       */
      flushDelay: 0,
    }
  }

  /**
   * Bytes of a record, without copying them
   * @param batch positioned at those bytes
   * @param size how many
   */
  protected static view(batch: ByteBuf, size: number): Uint8Array {
    const start = batch.arrayOffset + batch.readerIndex
    return batch.array.subarray(start, start + size)
  }

  /**
   * Says how busy it is
   * @param load share of a core
   */
  private measured(load: number): void {
    this.outbox.begin(ThreadKind.load, 0).writeFloat64(load)
    this.outbox.commit()
  }

  /**
   * Tells the main thread what went wrong
   * @param kind whether it stopped it from listening
   * @param error what went wrong
   */
  private report(kind: 'refused' | 'fault', error: unknown): void {
    this.answer({ kind, ...ThreadError.shared.describe(error) })
  }

  /**
   * Says something outside the batches
   * @param answer what to say
   */
  private answer(answer: ThreadAnswer): void {
    this.channel.postMessage(answer)
  }
}
