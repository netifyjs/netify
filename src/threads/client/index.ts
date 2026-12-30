import type { Outbound } from '../../channel/outbound/index.ts'

/**
 * Socket a connection thread can stop reading from
 */
export type ThreadReadable = {
  /**
   * Stops reading
   */
  pause(): void

  /**
   * Reads again
   */
  resume(): void
}

/**
 * A client's real socket on a connection thread
 * @class
 */
export abstract class ThreadClient<Socket extends ThreadReadable> {
  /**
   * Its id, the main thread uses the same one
   */
  public readonly id: number

  /**
   * The socket
   */
  public readonly socket: Socket

  /**
   * What's waiting for the socket
   */
  public abstract readonly outbound: Outbound

  /**
   * Whether its queue borrows bytes of the running batch
   */
  public isBorrowing: boolean

  /**
   * Whether the main thread paused it
   */
  private paused: boolean

  /**
   * Whether it's held back while the main thread catches up
   */
  private held: boolean

  /**
   * @param id its id
   * @param socket the socket
   */
  protected constructor(id: number, socket: Socket) {
    this.id = id
    this.socket = socket
    this.isBorrowing = false
    this.paused = false
    this.held = false
  }

  /**
   * Stops reading for the main thread's channel
   */
  public pause(): void {
    this.paused = true
    this.socket.pause()
  }

  /**
   * Reads again for the main thread's channel
   */
  public resume(): void {
    this.paused = false
    if (!this.held) this.socket.resume()
  }

  /**
   * Stops reading while the main thread catches up
   */
  public hold(): void {
    this.held = true
    this.socket.pause()
  }

  /**
   * Reads again once the main thread caught up
   */
  public release(): void {
    this.held = false
    if (!this.paused) this.socket.resume()
  }
}
