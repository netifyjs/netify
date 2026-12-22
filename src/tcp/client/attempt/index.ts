import type { Channel } from '../../../channel/index.ts'
import type {
  RuntimeSocket,
  RuntimeTimeout,
} from '../../../runtime/types/index.ts'
import type { DispatcherEvents, SocketData } from '../../dispatcher/index.ts'

/**
 * One connect in progress, settled by the first thing to happen
 * @class
 */
export class ConnectAttempt {
  /**
   * What the dispatcher reports back to
   */
  public readonly events: DispatcherEvents

  /**
   * Hands over the channel or the reason there isn't one
   */
  private readonly opening: PromiseWithResolvers<Channel>

  /**
   * Cancels the attempt, or undefined
   */
  private readonly signal: AbortSignal | undefined

  /**
   * Tells the runtime to give up
   */
  private readonly abandon: AbortController

  /**
   * Cancels on the signal
   */
  private readonly onAbort: () => void

  /**
   * Gives up on a slow connect, or null
   */
  private readonly timer: RuntimeTimeout | null

  /**
   * The socket once there is one, or null
   */
  private socket: RuntimeSocket<SocketData> | null

  /**
   * Whether it already worked or failed
   */
  private settled: boolean

  /**
   * Whether it was called off
   */
  private cancelled: boolean

  /**
   * Starts the clock and listens to the signal
   * @param timeout longest it may take in ms, 0 for no limit
   * @param signal cancels it, or undefined
   */
  public constructor(timeout: number, signal: AbortSignal | undefined) {
    this.opening = Promise.withResolvers<Channel>()
    void this.opening.promise.catch((): undefined => undefined)
    this.signal = signal
    this.abandon = new AbortController()
    this.socket = null
    this.settled = false
    this.cancelled = false
    this.events = {
      /**
       * Hands the live channel back to connect
       * @param channel the new connection
       */
      opened: (channel: Channel): void => {
        this.succeed(channel)
      },
      /**
       * Turns a socket or setup failure into a rejected connect
       * @param cause what went wrong
       */
      failed: (cause: Error): void => {
        this.fail(cause)
      },
    }
    this.onAbort = (): void => {
      this.cancel(new Error('Connect aborted', { cause: signal?.reason }))
    }
    this.timer = timeout > 0 ? this.countDown(timeout) : null
    signal?.addEventListener('abort', this.onAbort)
  }

  /**
   * Aborts once the attempt is called off
   */
  public get abandoned(): AbortSignal {
    return this.abandon.signal
  }

  /**
   * Resolves with the channel, rejects if it never opens
   */
  public get channel(): Promise<Channel> {
    return this.opening.promise
  }

  /**
   * Keeps an eye on the socket being opened
   * @param pending the runtime's connect
   */
  public follow(pending: Promise<RuntimeSocket<SocketData>>): void {
    pending.then(
      (socket: RuntimeSocket<SocketData>): void => {
        this.socket = socket
        if (this.cancelled) socket.terminate()
      },
      (cause: unknown): void => {
        this.fail(cause)
      },
    )
  }

  /**
   * Rejects the connect
   * @param cause what went wrong
   */
  public fail(cause: unknown): void {
    if (this.settle()) {
      this.opening.reject(new Error('Connection failed', { cause }))
    }
  }

  /**
   * Resolves the connect, or closes a channel that came too late
   * @param channel the new connection
   */
  private succeed(channel: Channel): void {
    if (this.cancelled) {
      void channel.close()
      return
    }

    if (this.settle()) this.opening.resolve(channel)
  }

  /**
   * Calls the connect off and drops its socket
   * @param error why
   */
  private cancel(error: Error): void {
    if (!this.settle()) return

    this.cancelled = true
    const channel = this.socket?.data
    if (channel === undefined) this.socket?.terminate()
    else void channel.close()

    this.abandon.abort()
    this.opening.reject(error)
  }

  /**
   * Stops the clock and the signal, false if that already happened
   */
  private settle(): boolean {
    if (this.settled) return false

    this.settled = true
    if (this.timer !== null) clearTimeout(this.timer)
    this.signal?.removeEventListener('abort', this.onAbort)
    return true
  }

  /**
   * Starts the clock
   * @param timeout longest it may take in ms
   */
  private countDown(timeout: number): RuntimeTimeout {
    const timer = setTimeout((): void => {
      this.cancel(new Error('Connect timed out'))
    }, timeout)

    timer.unref()
    return timer
  }
}
