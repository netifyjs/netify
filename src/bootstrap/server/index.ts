import {
  Dispatcher,
  type DispatcherEvents,
  type SocketData,
  type SocketOptions,
} from '../dispatcher/index.ts'
import type { Channel } from '../../channel/index.ts'
import type { ChannelSetup } from '../../channel/setup/index.ts'
import { Runtime } from '../../runtime/index.ts'
import type {
  RuntimeListenOptions,
  RuntimeListener,
  RuntimeTlsOptions,
} from '../../runtime/types/index.ts'
import { Admission } from '../admission/index.ts'
import { ServerChannel } from '../listener/index.ts'
import { SecureDispatcher } from '../secure/index.ts'

/**
 * Listen on a TCP port
 */
export type TcpBindOptions = {
  /**
   * Interface to bind, or all of them
   */
  readonly hostname?: string

  /**
   * Use 0 to let the OS pick a free port
   */
  readonly port: number
}

/**
 * Listen on a Unix domain socket
 */
export type UnixBindOptions = {
  /**
   * Filesystem path to create the socket at
   */
  readonly unix: string
}

/**
 * Either a TCP or a Unix target
 */
export type BindOptions = TcpBindOptions | UnixBindOptions

/**
 * How the listening socket itself behaves
 */
export type ServerOptions = {
  /**
   * Certificates for TLS
   */
  readonly tls?: RuntimeTlsOptions

  /**
   * Lets several processes share the port, which is what Cluster relies on
   */
  readonly reusePort?: boolean

  /**
   * Open connections allowed at once, extras get hung up on straight away
   */
  readonly maxConnections?: number

  /**
   * Open connections allowed from one IP or IPv6 /64, stops a single host hogging the server
   */
  readonly maxConnectionsPerAddress?: number

  /**
   * Milliseconds a TLS handshake may take, 10 seconds by default and 0 for no limit
   */
  readonly handshakeTimeout?: number

  /**
   * Decides whether to accept a socket before allocating a channel
   */
  readonly admit?: (address: string) => boolean
}

/**
 * Holds the active socket listener and swaps it on TLS reload
 * @class
 */
class ListenerSlot {
  /**
   * Active listening socket
   */
  private listener: RuntimeListener

  /**
   * Active TLS settings used for rollback on failure
   */
  private currentTls: RuntimeTlsOptions

  /**
   * Whether two listeners can bind the port together
   */
  private readonly reusePort: boolean

  /**
   * Opens a replacement listener with updated TLS settings
   */
  private readonly open: (
    tls: RuntimeTlsOptions,
  ) => RuntimeListener | Promise<RuntimeListener>

  /**
   * Whether the listener stopped accepting
   */
  private stopped: boolean

  /**
   * Wraps the initial TLS listener
   * @param listener initial listening socket
   * @param tls active TLS settings
   * @param reusePort whether the port allows simultaneous binds
   * @param open builds a replacement listener
   */
  public constructor(
    listener: RuntimeListener,
    tls: RuntimeTlsOptions,
    reusePort: boolean,
    open: (
      tls: RuntimeTlsOptions,
    ) => RuntimeListener | Promise<RuntimeListener>,
  ) {
    this.listener = listener
    this.currentTls = tls
    this.reusePort = reusePort
    this.open = open
    this.stopped = false
  }

  /**
   * Stops accepting new connections on the active listener
   */
  public stop(): void {
    this.stopped = true
    this.listener.stop(false)
  }

  /**
   * Replaces the listening socket with updated TLS settings
   * @param tls replacement certificates and TLS settings
   */
  public async reloadTls(tls: RuntimeTlsOptions): Promise<void> {
    if (this.stopped) throw new Error('Server is closed')

    if (this.listener.reloadTls !== undefined) {
      try {
        this.listener.reloadTls(tls)
        this.currentTls = tls
      } catch (cause) {
        throw new Error('TLS reload failed', { cause })
      }

      return
    }

    if (this.reusePort) {
      let next: RuntimeListener
      try {
        next = await this.open(tls)
      } catch (cause) {
        throw new Error('TLS reload failed', { cause })
      }

      const previous = this.listener
      this.listener = next
      this.currentTls = tls
      previous.stop(false)
      return
    }

    const previousTls = this.currentTls
    this.listener.stop(false)

    try {
      this.listener = await this.open(tls)
      this.currentTls = tls
    } catch (cause) {
      try {
        this.listener = await this.open(previousTls)
      } catch (rollbackCause) {
        throw new Error('TLS reload rollback failed', {
          cause: rollbackCause,
        })
      }

      throw new Error('TLS reload failed', { cause })
    }
  }
}

/**
 * Builder for servers, every accepted connection gets its own channel
 * @class
 */
export class ServerBootstrap {
  /**
   * Every IPv4 interface
   */
  public static readonly defaultHostname: string = '0.0.0.0'

  /**
   * Default of 10 seconds for a TLS handshake
   */
  public static readonly defaultHandshakeTimeout: number = 10_000

  /**
   * Builds each child's pipeline, or null
   */
  private initializer: ChannelSetup | null

  /**
   * Settings for the listening socket
   */
  private serverSettings: ServerOptions

  /**
   * Settings every accepted channel gets
   */
  private childSettings: SocketOptions

  /**
   * Starts with no handler and default settings
   */
  public constructor() {
    this.initializer = null
    this.serverSettings = {}
    this.childSettings = {}
  }

  /**
   * Builds each accepted channel's pipeline
   * @param setup adds the handlers
   */
  public childHandler(setup: ChannelSetup): this {
    this.initializer = setup
    return this
  }

  /**
   * Settings for the listening socket, like TLS and port sharing
   * @param options replaces anything set before
   */
  public options(options: ServerOptions): this {
    const reason = ServerBootstrap.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    this.serverSettings = options
    return this
  }

  /**
   * Why the server options are invalid, or null
   * @param options what the caller passed in
   */
  private static refusal(options: ServerOptions): string | null {
    if (
      options.maxConnections !== undefined &&
      (!Number.isInteger(options.maxConnections) || options.maxConnections < 1)
    ) {
      return 'Connection limit is invalid'
    }

    if (
      options.maxConnectionsPerAddress !== undefined &&
      (!Number.isInteger(options.maxConnectionsPerAddress) ||
        options.maxConnectionsPerAddress < 1)
    ) {
      return 'Per-address limit is invalid'
    }

    if (
      options.handshakeTimeout !== undefined &&
      (!Number.isInteger(options.handshakeTimeout) ||
        options.handshakeTimeout < 0)
    ) {
      return 'Handshake timeout is invalid'
    }

    return null
  }

  /**
   * Settings every accepted channel gets, like noDelay and water marks
   * @param options replaces anything set before
   */
  public childOptions(options: SocketOptions): this {
    this.childSettings = options
    return this
  }

  /**
   * Starts listening and resolves once the socket is bound
   * @param address TCP host and port, or a Unix socket path
   */
  public async bind(address: BindOptions): Promise<ServerChannel> {
    const initializer = this.initializer
    if (initializer === null) throw new Error('Handler is not set')

    const children = new Set<Channel>()
    const events: DispatcherEvents = {
      ...this.admission(),
      /**
       * Tracks the child from accept
       * @param channel the new child
       */
      accepted: (channel: Channel): void => {
        children.add(channel)
        void channel.closed.then((): void => {
          children.delete(channel)
        })
      },
      /**
       * Already tracked
       */
      opened: (): void => {
        return
      },
      /**
       * A child that never got going has nothing to clean up
       */
      failed: (): void => {
        return
      },
    }
    const dispatcher = this.dispatcher(initializer, events)

    try {
      return await this.listen(address, dispatcher, children)
    } catch (cause) {
      throw new Error('Bind failed', { cause })
    }
  }

  /**
   * Admission hooks for connection limits and custom filters, or none
   */
  private admission(): Pick<DispatcherEvents, 'admit' | 'release'> {
    const maxTotal =
      this.serverSettings.maxConnections ?? Number.POSITIVE_INFINITY
    const maxPerAddress =
      this.serverSettings.maxConnectionsPerAddress ?? Number.POSITIVE_INFINITY
    const unlimited = Number.POSITIVE_INFINITY
    const filter = this.serverSettings.admit
    if (
      maxTotal === unlimited &&
      maxPerAddress === unlimited &&
      filter === undefined
    ) {
      return {}
    }

    if (
      maxTotal === unlimited &&
      maxPerAddress === unlimited &&
      filter !== undefined
    ) {
      return {
        /**
         * Turns away peers rejected by the admission hook
         * @param address the peer's IP
         */
        admit: (address: string): boolean => filter(address),
      }
    }

    const admission = new Admission(maxTotal, maxPerAddress)
    return {
      /**
       * Turns away rejected peers or connections past the limits
       * @param address the peer's IP
       */
      admit: (address: string): boolean => {
        if (filter !== undefined && !filter(address)) return false
        return admission.admit(address)
      },
      /**
       * Frees the slot an admitted connection held
       * @param address the peer's IP
       */
      release: (address: string): void => {
        admission.release(address)
      },
    }
  }

  /**
   * A dispatcher that times TLS handshakes, or a plain one
   * @param initializer adds handlers to each child
   * @param events hears about children opening
   */
  private dispatcher(
    initializer: ChannelSetup,
    events: DispatcherEvents,
  ): Dispatcher {
    if (this.serverSettings.tls === undefined) {
      return new Dispatcher(initializer, this.childSettings, events)
    }

    const handshakeTimeout =
      this.serverSettings.handshakeTimeout ??
      ServerBootstrap.defaultHandshakeTimeout
    return new SecureDispatcher(
      initializer,
      this.childSettings,
      events,
      handshakeTimeout,
    )
  }

  /**
   * Opens a listener via the active runtime for a TCP or Unix address
   * @param address TCP host and port, or a Unix socket path
   * @param dispatcher turns socket callbacks into channel events
   * @param children shared with the returned ServerChannel
   */
  private async listen(
    address: BindOptions,
    dispatcher: Dispatcher,
    children: Set<Channel>,
  ): Promise<ServerChannel> {
    const initialTls = this.serverSettings.tls
    const socket = dispatcher.handler()

    if ('unix' in address) {
      if (initialTls === undefined) {
        const listener = await Runtime.current.listen<SocketData>({
          /**
           * Socket file to create
           */
          unix: address.unix,
          /**
           * Callbacks shared by every accepted socket
           */
          socket,
        })
        return new ServerChannel({ unix: address.unix }, children, (): void => {
          listener.stop(false)
        })
      }

      const openUnix = (tls: RuntimeTlsOptions): Promise<RuntimeListener> =>
        Runtime.current.listen<SocketData>({
          /**
           * Socket file to create
           */
          unix: address.unix,
          /**
           * Callbacks shared by every accepted socket
           */
          socket,
          /**
           * Active TLS certificates
           */
          tls,
        })
      const initialListener = await openUnix(initialTls)
      const slot = new ListenerSlot(
        initialListener,
        initialTls,
        false,
        openUnix,
      )
      return new ServerChannel(
        { unix: address.unix },
        children,
        (): void => {
          slot.stop()
        },
        {
          /**
           * Swaps the Unix listener with new certificates
           * @param tls replacement certificates
           */
          reloadTls: (tls: RuntimeTlsOptions): Promise<void> =>
            slot.reloadTls(tls),
        },
      )
    }

    const reusePort = this.serverSettings.reusePort ?? false
    const settings: RuntimeListenOptions<SocketData> = {
      /**
       * Interface to bind
       */
      hostname: address.hostname ?? ServerBootstrap.defaultHostname,
      /**
       * Port to bind, 0 for any
       */
      port: address.port,
      /**
       * Off unless asked for
       */
      reusePort,
      /**
       * Callbacks shared by every accepted socket
       */
      socket,
      ...(initialTls === undefined ? {} : { tls: initialTls }),
    }
    const listener = await Runtime.current.listen<SocketData>(settings)
    if (initialTls === undefined) {
      return new ServerChannel(
        { hostname: listener.hostname, port: listener.port },
        children,
        (): void => {
          listener.stop(false)
        },
      )
    }

    const boundHostname = listener.hostname
    const boundPort = listener.port
    const openTcp = (tls: RuntimeTlsOptions): Promise<RuntimeListener> => {
      const nextSettings: RuntimeListenOptions<SocketData> = {
        /**
         * Bound interface
         */
        hostname: boundHostname,
        /**
         * Bound port
         */
        port: boundPort,
        /**
         * Port sharing flag
         */
        reusePort,
        /**
         * Callbacks shared by every accepted socket
         */
        socket,
        /**
         * Replacement TLS certificates
         */
        tls,
      }
      return Runtime.current.listen<SocketData>(nextSettings)
    }
    const slot = new ListenerSlot(listener, initialTls, reusePort, openTcp)
    return new ServerChannel(
      { hostname: boundHostname, port: boundPort },
      children,
      (): void => {
        slot.stop()
      },
      {
        /**
         * Swaps the TCP listener with new certificates
         * @param tls replacement certificates
         */
        reloadTls: (tls: RuntimeTlsOptions): Promise<void> =>
          slot.reloadTls(tls),
      },
    )
  }
}
