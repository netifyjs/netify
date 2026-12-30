import type { Channel } from '../../../channel/index.ts'
import { ChannelProbe } from '../../../inspection/channel/index.ts'
import type {
  ConnectionSource,
  ConnectionTransport,
} from '../../../inspection/connection/index.ts'
import { ListenerProbe } from '../../../inspection/listener/index.ts'
import type { ProbedThread } from '../../../inspection/thread/index.ts'
import { ShutdownEvent } from '../../../channel/shutdown/index.ts'
import type { RuntimeTlsOptions } from '../../../runtime/types/index.ts'
import type { DrainOptions } from '../drain/index.ts'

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
 * Extra hooks for ServerChannel
 */
export type ServerChannelOptions = {
  /**
   * How its connection threads are doing, if it has any
   */
  readonly threads?: (() => readonly ProbedThread[]) | undefined

  /**
   * Swaps TLS settings for future connections
   */
  readonly reloadTls?: (tls: RuntimeTlsOptions) => void | Promise<void>

  /**
   * What to call a connection, or null for its address
   */
  readonly nameOf?: (channel: Channel) => string | null

  /**
   * How clients connect to it, tcp by default
   */
  readonly transport?: 'tcp' | 'websocket'

  /**
   * Cuts off whoever is still connected after the server stopped
   */
  readonly cut?: () => void | Promise<void>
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
   * Longest a client may take to hang up once it was told to, in ms
   */
  private static readonly goodbye: number = 1000

  /**
   * Settles once the server stopped and every connection closed
   */
  public readonly closed: Promise<void>

  /**
   * Stops accepting
   */
  private readonly stop: () => void | Promise<void>

  /**
   * Swaps TLS settings for future connections, or null
   */
  private readonly tlsReloader:
    ((tls: RuntimeTlsOptions) => void | Promise<void>) | null

  /**
   * Where it listens
   */
  private readonly bound: ServerAddress

  /**
   * Connections still open
   */
  private readonly children: ReadonlySet<Channel>

  /**
   * What to call a connection, or null
   */
  private readonly namer: ((channel: Channel) => string | null) | null

  /**
   * How clients connect to it
   */
  private readonly transport: 'tcp' | 'websocket'

  /**
   * Cuts off whoever is still connected after it stopped, or null
   */
  private readonly cutter: (() => void | Promise<void>) | null

  /**
   * How its connection threads are doing, if it has any
   */
  private readonly threads: (() => readonly ProbedThread[]) | undefined

  /**
   * Resolves closed
   */
  private readonly closing: PromiseWithResolvers<undefined>

  /**
   * Whether it stopped accepting
   */
  private stopped: boolean

  /**
   * Whether a drain is running
   */
  private draining: boolean

  /**
   * Resolves an active drain timer early on close, or null
   */
  private drainCancel: (() => void) | null

  /**
   * In-flight TLS reload gate for serialising concurrent reloads, or null
   */
  private reloading: Promise<void> | null

  /**
   * @param address where it listens
   * @param children connections still open, kept up to date by the bootstrap
   * @param stop stops accepting
   * @param options optional hooks such as TLS reload
   */
  public constructor(
    address: ServerAddress,
    children: ReadonlySet<Channel>,
    stop: () => void | Promise<void>,
    options: ServerChannelOptions = {},
  ) {
    this.bound = address
    this.children = children
    this.stop = stop
    this.tlsReloader = options.reloadTls ?? null
    this.namer = options.nameOf ?? null
    this.transport = options.transport ?? 'tcp'
    this.cutter = options.cut ?? null
    this.threads = options.threads
    this.closing = Promise.withResolvers<undefined>()
    this.closed = this.closing.promise
    this.stopped = false
    this.draining = false
    this.drainCancel = null
    this.reloading = null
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
   * Whether a drain is in progress
   */
  public get isDraining(): boolean {
    return this.draining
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
   * Looks at every connection up close
   */
  public probe(): ListenerProbe<Channel> {
    const { bound, namer } = this
    const transport = 'unix' in bound ? 'unix' : this.transport

    return new ListenerProbe<Channel>({
      transport,
      address:
        'unix' in bound
          ? bound.unix
          : ListenerProbe.join(bound.hostname, bound.port),
      threads: this.threads,
      list: (): Iterable<Channel> => this.children,
      has: (source: ConnectionSource): source is Channel =>
        this.children.has(source as Channel),
      build: (channel: Channel, isNew: boolean): ChannelProbe =>
        this.examine(channel, transport, namer, isNew),
    })
  }

  /**
   * Puts a connection under the glass
   * @param channel the connection
   * @param transport how it gets here
   * @param namer what to call it, or null
   * @param isNew whether it connected since the last look
   */
  protected examine(
    channel: Channel,
    transport: ConnectionTransport,
    namer: ((channel: Channel) => string | null) | null,
    isNew: boolean,
  ): ChannelProbe {
    return new ChannelProbe(channel, transport, namer, isNew)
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
    this.draining = true
    try {
      const stopping = this.stopAccepting()

      const channels = [...this.children]
      const event = new ShutdownEvent(Date.now() + timeout)
      for (const channel of channels) {
        channel.pipeline.fireUserEventTriggered(event)
      }

      const signal = options.signal
      if (channels.length > 0 && signal?.aborted !== true) {
        const expiry = Promise.withResolvers<undefined>()
        const cancel = (): void => {
          expiry.resolve(undefined)
        }
        this.drainCancel = cancel
        const timer = setTimeout(cancel, timeout)
        timer.unref()

        if (signal !== undefined) {
          signal.addEventListener('abort', cancel, {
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
          if (this.drainCancel === cancel) this.drainCancel = null
          clearTimeout(timer)
          if (signal !== undefined) {
            signal.removeEventListener('abort', cancel)
          }
        }
      }

      await this.closeChildren()
      await this.settle(stopping)
    } finally {
      this.draining = false
      this.closing.resolve(undefined)
    }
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
   * Whether the server has already stopped accepting
   */
  private hasStopped(): boolean {
    return this.stopped
  }

  /**
   * Swaps TLS certificates for new connections while open channels stay alive
   * @param tls replacement certificates and TLS settings
   */
  public async reloadTls(tls: RuntimeTlsOptions): Promise<void> {
    if (this.hasStopped()) throw new Error('Server is closed')
    if (!this.canReloadTls()) throw new Error('TLS is not enabled')

    const previous = this.reloading
    const gate = Promise.withResolvers<undefined>()
    this.reloading = gate.promise
    try {
      if (previous !== null) await previous
      if (this.hasStopped()) throw new Error('Server is closed')

      await this.performReloadTls(tls)
      if (this.hasStopped()) {
        void this.stopAccepting()
        throw new Error('Server is closed')
      }
    } finally {
      if (this.reloading === gate.promise) this.reloading = null
      gate.resolve(undefined)
    }
  }

  /**
   * Stops accepting and closes every connection
   */
  public async close(): Promise<void> {
    if (this.stopped) {
      const cancel = this.drainCancel
      this.drainCancel = null
      cancel?.()
      return this.closed
    }

    this.stopped = true
    try {
      const stopping = this.stopAccepting()
      await this.closeChildren()
      await this.settle(stopping)
    } finally {
      this.draining = false
      this.closing.resolve(undefined)
    }
  }

  /**
   * Whether TLS reload is configured on this server
   */
  protected canReloadTls(): boolean {
    return this.tlsReloader !== null
  }

  /**
   * Executes the configured TLS reload hook
   * @param tls replacement certificates and TLS settings
   */
  protected performReloadTls(tls: RuntimeTlsOptions): void | Promise<void> {
    return this.tlsReloader?.(tls)
  }

  /**
   * Stops accepting new connections on the underlying listener
   */
  protected stopAccepting(): void | Promise<void> {
    return this.stop()
  }

  /**
   * Cuts off whoever is still connected after it stopped
   */
  protected cutOff(): void | Promise<void> {
    return this.cutter?.()
  }

  /**
   * Waits for the listener to go, cutting off clients that never hang up
   * @param stopping settles once it's gone
   */
  private async settle(stopping: void | Promise<void>): Promise<void> {
    const timer = setTimeout((): void => {
      void this.cutOff()
    }, ServerChannel.goodbye)

    try {
      await stopping
    } finally {
      clearTimeout(timer)
    }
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
