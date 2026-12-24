import { ThreadKind } from '../kind/index.ts'
import type { ThreadLink } from '../link/index.ts'

/**
 * Stands in for a socket held by a connection thread
 * @class
 */
export abstract class ThreadPeer {
  /**
   * State of a socket that isn't open yet
   */
  protected static readonly opening: number = 0

  /**
   * State of an open socket
   */
  protected static readonly open: number = 1

  /**
   * State of a socket on its way out
   */
  protected static readonly closing: number = 2

  /**
   * State of a socket that's gone
   */
  protected static readonly closed: number = 3

  /**
   * Thread that holds it, from 0
   */
  public get thread(): number {
    return this.link.slot
  }

  /**
   * Bytes it may send before the thread confirms the previous ones
   */
  public static readonly window: number = 1024 * 1024

  /**
   * Thread holding the real socket
   */
  protected readonly link: ThreadLink

  /**
   * Its id on that thread
   */
  protected readonly id: number

  /**
   * How far along it is, numbered like a browser WebSocket
   */
  protected state: number

  /**
   * Bytes stuck on the thread
   */
  private stuck: number

  /**
   * Bytes sent since the last check
   */
  private sent: number

  /**
   * Whether the thread still has to answer a check
   */
  private checking: boolean

  /**
   * Whether a send was turned down and a drain is due
   */
  private waiting: boolean

  /**
   * Whether the channel stopped reading
   */
  private paused: boolean

  /**
   * What arrived after the channel stopped reading, or null
   */
  private held: (() => void)[] | null

  /**
   * @param link thread holding the real socket
   * @param id its id on that thread
   */
  protected constructor(link: ThreadLink, id: number) {
    this.link = link
    this.id = id
    this.state = ThreadPeer.opening
    this.stuck = 0
    this.sent = 0
    this.checking = false
    this.waiting = false
    this.paused = false
    this.held = null
  }

  /**
   * Bytes stuck on the way to the client
   */
  public getBufferedAmount(): number {
    const { outbox } = this.link
    return outbox.isFull ? this.stuck + outbox.backlog : this.stuck
  }

  /**
   * Stops reading from the client
   */
  public pause(): void {
    this.paused = true
    this.tell(ThreadKind.pause)
  }

  /**
   * Reads from the client again
   */
  public resume(): void {
    this.paused = false
    this.tell(ThreadKind.resume)
    if (this.held !== null) {
      queueMicrotask((): void => {
        this.release()
      })
    }
  }

  /**
   * Cuts it off
   */
  public terminate(): void {
    if (this.state === ThreadPeer.closed) return

    this.tell(ThreadKind.terminate)
    this.state = ThreadPeer.closed
    this.release()
  }

  /**
   * Notes bytes stuck on the thread, or none
   * @param bytes how many
   */
  public backedUp(bytes: number): void {
    this.stuck = bytes
    if (bytes === 0) this.drain()
  }

  /**
   * Notes that everything up to the last check is out
   */
  public checked(): void {
    this.checking = false
    if (this.sent >= ThreadPeer.window) this.check()

    this.drain()
  }

  /**
   * Lets the channel send again if it was turned down
   */
  public drain(): void {
    if (!this.waiting || !this.hasRoom) return

    this.waiting = false
    this.link.waiting.delete(this)
    if (this.state === ThreadPeer.open) this.drained()
  }

  /**
   * Notes that the thread died with the real socket
   */
  public abstract lost(): void

  /**
   * Tells the channel it can send again
   */
  protected abstract drained(): void

  /**
   * Sends the thread a record without content
   * @param kind what it means
   */
  protected tell(kind: number): void {
    if (this.state !== ThreadPeer.closed) this.link.outbox.signal(kind, this.id)
  }

  /**
   * Whether something can't be handed over yet
   */
  protected get isHeld(): boolean {
    return this.paused || this.held !== null
  }

  /**
   * Keeps something for later
   * @param deliver hands it to the channel
   */
  protected hold(deliver: () => void): void {
    this.held ??= []
    this.held.push(deliver)
  }

  /**
   * Hands over what was held for as long as the channel reads
   */
  protected release(): void {
    while (
      this.held !== null &&
      (!this.paused || this.state !== ThreadPeer.open)
    ) {
      const deliver = this.held.shift()
      if (deliver === undefined) this.held = null
      else deliver()
    }
  }

  /**
   * Notes that the real socket is gone
   * @param report tells the channel
   */
  protected finish(report: () => void): void {
    if (this.held !== null && this.state === ThreadPeer.open) {
      this.hold((): void => {
        this.finish(report)
      })
      return
    }

    this.state = ThreadPeer.closed
    this.held = null
    this.link.waiting.delete(this)
    report()
  }

  /**
   * Whether something can be sent now
   */
  protected takes(): boolean {
    if (this.state !== ThreadPeer.open) return false
    if (this.hasRoom) return true

    this.waiting = true
    this.link.waiting.add(this)
    return false
  }

  /**
   * Counts bytes on their way to the thread
   * @param bytes how many
   */
  protected count(bytes: number): void {
    this.sent += bytes
    if (this.sent >= ThreadPeer.window && !this.checking) this.check()
  }

  /**
   * Whether nothing is in the way of another send
   */
  private get hasRoom(): boolean {
    return (
      this.stuck === 0 &&
      this.sent < ThreadPeer.window &&
      !this.link.outbox.isFull
    )
  }

  /**
   * Asks the thread to confirm what was sent
   */
  private check(): void {
    this.sent = 0
    this.checking = true
    this.link.outbox.signal(ThreadKind.check, this.id)
  }
}
