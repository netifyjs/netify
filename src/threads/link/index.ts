import type { ByteBuf } from '../../buffer/index.ts'
import type { RuntimeThread } from '../../runtime/types/index.ts'
import type { ThreadAnswer } from '../answer/index.ts'
import { ThreadError } from '../error/index.ts'
import { ThreadInbox } from '../inbox/index.ts'
import { ThreadKind } from '../kind/index.ts'
import { ThreadLine } from '../line/index.ts'
import { ThreadOutbox } from '../outbox/index.ts'
import type { ThreadPeer } from '../peer/index.ts'
import { ThreadRing } from '../ring/index.ts'
import type { ThreadSetup } from '../setup/index.ts'
import type { ThreadStart } from '../start/index.ts'

/**
 * Who a link reports to
 */
export type ThreadLinkEvents = {
  /**
   * Its place in the pool, from 0
   */
  readonly slot: number

  /**
   * Bytes a socket sends before asking the thread to confirm them
   */
  readonly window: number

  /**
   * Hears about anything that went wrong on the thread
   */
  failed(error: unknown): void

  /**
   * Hears that the thread died by itself
   */
  died(error: unknown): void
}

/**
 * The main thread's side of one connection thread
 * @class
 */
export abstract class ThreadLink<Peer extends ThreadPeer = ThreadPeer> {
  /**
   * Shared memory for what goes to the thread
   */
  private static readonly downBytes: number = 4 * 1024 * 1024

  /**
   * Shared memory for what comes back
   */
  private static readonly upBytes: number = 1024 * 1024

  /**
   * Records on their way to the thread
   */
  public readonly outbox: ThreadOutbox

  /**
   * Bytes a socket sends before asking the thread to confirm them
   */
  public readonly window: number

  /**
   * Sockets waiting for room to send
   */
  public readonly waiting: Set<ThreadPeer>

  /**
   * Its sockets by id
   */
  protected readonly peers: Map<number, Peer>

  /**
   * The thread
   */
  private readonly thread: RuntimeThread

  /**
   * Who it reports to
   */
  private readonly events: ThreadLinkEvents

  /**
   * Waiting for the thread's answers, oldest first
   */
  private readonly listening: PromiseWithResolvers<ThreadAnswer>[]

  /**
   * Settles once the thread is gone
   */
  private readonly ending: PromiseWithResolvers<undefined>

  /**
   * Whether it stopped accepting
   */
  private stopped: boolean

  /**
   * Whether the server is closing
   */
  private closing: boolean

  /**
   * Whether the thread is gone
   */
  private gone: boolean

  /**
   * What it last said about its load, or null
   */
  private used: number | null

  /**
   * @param thread the thread
   * @param transport what it will listen for
   * @param events who it reports to
   */
  protected constructor(
    thread: RuntimeThread,
    transport: ThreadStart['transport'],
    events: ThreadLinkEvents,
  ) {
    const incoming = ThreadRing.memory(ThreadLink.downBytes)
    const outgoing = ThreadRing.memory(ThreadLink.upBytes)
    const knock = (): void => {
      if (!this.gone) thread.postMessage(0)
    }

    this.thread = thread
    this.events = events
    this.window = events.window
    this.outbox = new ThreadOutbox(
      new ThreadRing(incoming),
      knock,
      queueMicrotask,
      (): void => {
        this.roomy()
      },
    )
    this.waiting = new Set<ThreadPeer>()
    this.peers = new Map<number, Peer>()
    this.listening = []
    this.ending = Promise.withResolvers<undefined>()
    this.stopped = false
    this.closing = false
    this.gone = false
    this.used = null

    const inbox = new ThreadInbox(
      new ThreadRing(outgoing),
      (kind: number, id: number, size: number, batch: ByteBuf): void => {
        if (kind === ThreadKind.stop) this.stoppedAccepting()
        else if (kind === ThreadKind.load) this.used = batch.readFloat64()
        else if (!this.gone) this.receive(kind, id, size, batch)
      },
      (error: unknown): void => {
        events.failed(error)
      },
      knock,
    )
    const line = new ThreadLine(inbox, this.outbox)
    thread.onMessage((message: unknown): void => {
      if (message === 0) line.woken()
      else this.answered(message as ThreadAnswer)
    })
    thread.onError((error: unknown): void => {
      this.die(error)
    })
    thread.onClose((): void => {
      this.die(null)
    })

    const start: ThreadStart = { transport, incoming, outgoing }
    thread.postMessage(start)
  }

  /**
   * Its place in the pool, from 0
   */
  public get slot(): number {
    return this.events.slot
  }

  /**
   * Sockets it holds
   */
  public get size(): number {
    return this.peers.size
  }

  /**
   * Whether the server is closing
   */
  protected get isClosing(): boolean {
    return this.closing
  }

  /**
   * Share of a core it used before the last answer, or null
   */
  public get load(): number | null {
    return this.used
  }

  /**
   * Asks how busy it's been
   */
  public measure(): void {
    if (!this.gone) this.outbox.signal(ThreadKind.load, 0)
  }

  /**
   * Whether the thread has stopped
   */
  public get isGone(): boolean {
    return this.gone
  }

  /**
   * Starts listening or swaps certificates, or throws
   * @param setup address, certificates and limits
   */
  public async listen(
    setup: ThreadSetup,
  ): Promise<{ readonly hostname: string; readonly port: number }> {
    if (this.gone) throw new Error('Thread exited')

    const answered = Promise.withResolvers<ThreadAnswer>()
    this.listening.push(answered)
    this.thread.postMessage(setup)

    const answer = await answered.promise
    if (answer.kind === 'listening') return answer

    throw ThreadError.shared.revive(answer)
  }

  /**
   * Stops accepting and settles once its sockets are gone
   * @param now whether open sockets are cut off
   */
  public stop(now: boolean): Promise<void> {
    if (this.gone) return this.ending.promise

    this.closing = true
    if (now) this.end()
    else this.outbox.signal(ThreadKind.stop, 0)

    return this.ending.promise
  }

  /**
   * Lets the process exit while the thread is running
   */
  public unref(): void {
    this.thread.unref()
  }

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
   * Lets waiting sockets send again
   */
  protected roomy(): void {
    for (const peer of this.waiting) peer.drain()
  }

  /**
   * Cleans up once the thread is gone
   */
  protected left(): void {
    return
  }

  /**
   * Forgets a socket that closed
   * @param id the socket
   */
  protected forget(id: number): void {
    this.peers.delete(id)
    this.settle()
  }

  /**
   * Parts with a thread that has nothing left to hold
   */
  protected retire(): void {
    this.end()
  }

  /**
   * Reports the thread as stopped
   */
  protected part(): void {
    this.ending.resolve(undefined)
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
   * Handles what the thread says outside its batches
   * @param answer what it said
   */
  private answered(answer: ThreadAnswer): void {
    if (answer.kind === 'fault')
      this.events.failed(ThreadError.shared.revive(answer))
    else this.listening.shift()?.resolve(answer)
  }

  /**
   * Notes that nobody else will connect
   */
  private stoppedAccepting(): void {
    this.stopped = true
    this.settle()
  }

  /**
   * Ends the thread once it stopped and its sockets are gone
   */
  private settle(): void {
    if (this.stopped && this.peers.size === 0) this.retire()
  }

  /**
   * Ends the thread
   */
  protected end(): void {
    if (this.gone) return

    this.release(null)
    void this.thread.terminate()
  }

  /**
   * Notes that the thread died by itself
   * @param error what killed it, or null
   */
  private die(error: unknown): void {
    if (this.gone) return

    this.release(error)
    void this.thread.terminate()
    this.events.died(error)
  }

  /**
   * Closes whatever sockets are left
   * @param error what killed the thread, or null
   */
  private release(error: unknown): void {
    this.gone = true
    this.part()

    const refusal = ThreadError.shared.describe(
      error ?? new Error('Thread exited'),
    )
    for (const waiting of this.listening.splice(0)) {
      waiting.resolve({ kind: 'refused', ...refusal })
    }

    const peers = [...this.peers.values()]
    this.peers.clear()
    for (const peer of peers) peer.lost()
    this.left()
  }
}
