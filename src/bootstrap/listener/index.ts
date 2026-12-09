import type { Channel } from '../../channel/index.ts'
import { ShutdownEvent } from '../../channel/shutdown/index.ts'

/**
 * Where a server listens
 */
export type ServerAddress =
  | {
      /**
       * Interface it's bound to
       */
      readonly hostname: string

      /**
       * Port it's bound to
       */
      readonly port: number
    }
  | {
      /**
       * Socket file it's bound to
       */
      readonly unix: string
    }

/**
 * Settings for ServerChannel.drain
 */
export type DrainOptions = {
  /**
   * Milliseconds to wait for open connections before closing them, 5000 by default
   */
  readonly timeout?: number

  /**
   * Cancels the wait early and closes remaining connections
   */
  readonly signal?: AbortSignal
}

/**
 * A listening server and the connections it accepted
 * @class
 */
export class ServerChannel {
  /**
   * Default drain timeout in milliseconds
   */
  public static readonly defaultDrainTimeout: number = 5000

  /**
   * Settles once the server stopped and every connection closed
   */
  public readonly closed: Promise<void>

  /**
   * Stops accepting
   */
  private readonly stop: () => void

  /**
   * Where it listens
   */
  private readonly bound: ServerAddress

  /**
   * Connections still open
   */
  private readonly children: ReadonlySet<Channel>

  /**
   * Resolves closed
   */
  private readonly closing: PromiseWithResolvers<undefined>

  /**
   * Whether it stopped accepting
   */
  private stopped: boolean

  /**
   * @param address where it listens
   * @param children connections still open, kept up to date by the bootstrap
   * @param stop stops accepting
   */
  public constructor(
    address: ServerAddress,
    children: ReadonlySet<Channel>,
    stop: () => void,
  ) {
    this.bound = address
    this.children = children
    this.stop = stop
    this.closing = Promise.withResolvers<undefined>()
    this.closed = this.closing.promise
    this.stopped = false
  }

  /**
   * Where it listens
   */
  public get address(): ServerAddress {
    return this.bound
  }

  /**
   * Interface it's bound to, or throws for a socket file
   */
  public get hostname(): string {
    if ('unix' in this.bound) throw new Error('Server has no hostname')

    return this.bound.hostname
  }

  /**
   * Port it's bound to, or throws for a socket file
   */
  public get port(): number {
    if ('unix' in this.bound) throw new Error('Server has no port')

    return this.bound.port
  }

  /**
   * Whether it still accepts connections
   */
  public get isOpen(): boolean {
    return !this.stopped
  }

  /**
   * Connections still open
   */
  public get connections(): number {
    return this.children.size
  }

  /**
   * Accepted channels that are still open
   */
  public get channels(): readonly Channel[] {
    return [...this.children]
  }

  /**
   * Stops accepting, notifies open channels and waits for them to close before closing the rest
   * @param options drain timeout and abort signal
   */
  public async drain(options: DrainOptions = {}): Promise<void> {
    const timeout = options.timeout ?? ServerChannel.defaultDrainTimeout
    if (!Number.isFinite(timeout) || timeout < 0) {
      throw new RangeError('Timeout is invalid')
    }

    if (this.stopped) return this.closed

    this.stopped = true
    this.stop()

    const channels = [...this.children]
    const event = new ShutdownEvent(Date.now() + timeout)
    for (const channel of channels) {
      channel.pipeline.fireUserEventTriggered(event)
    }

    const signal = options.signal
    if (channels.length > 0 && signal?.aborted !== true) {
      const expiry = Promise.withResolvers<undefined>()
      const timer = setTimeout((): void => {
        expiry.resolve(undefined)
      }, timeout)
      timer.unref()

      const onAbort = (): void => {
        expiry.resolve(undefined)
      }
      if (signal !== undefined) {
        signal.addEventListener('abort', onAbort, {
          /**
           * Fires at most once
           */
          once: true,
        })
      }

      try {
        await Promise.race([
          Promise.all(
            channels.map((channel: Channel): Promise<void> => channel.closed),
          ),
          expiry.promise,
        ])
      } finally {
        clearTimeout(timer)
        if (signal !== undefined) {
          signal.removeEventListener('abort', onAbort)
        }
      }
    }

    await this.closeChildren()
    this.closing.resolve(undefined)
  }

  /**
   * Stops accepting, tells every connection and closes what's left after the timeout
   * @param timeout milliseconds before the rest are closed
   */
  public async shutdownGracefully(timeout = 10000): Promise<void> {
    await this.drain({
      /**
       * Wait duration before closing remaining channels
       */
      timeout,
    })
  }

  /**
   * Stops accepting and closes every connection
   */
  public async close(): Promise<void> {
    if (this.stopped) return this.closed

    this.stopped = true
    this.stop()
    await this.closeChildren()
    this.closing.resolve(undefined)
  }

  /**
   * Closes every connection still open
   */
  private async closeChildren(): Promise<void> {
    await Promise.all(
      [...this.children].map((channel: Channel): Promise<void> =>
        channel.close(),
      ),
    )
  }
}
