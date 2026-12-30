import { Channel } from '../../../channel/index.ts'
import type { ChannelSetup } from '../../../channel/setup/index.ts'
import { ConsoleLogger } from '../../../logger/index.ts'
import { News } from '../../../news/index.ts'
import type { ProbedThread } from '../../../inspection/thread/index.ts'
import { Runtime } from '../../../runtime/index.ts'
import type {
  RuntimeListenOptions,
  RuntimeListener,
  RuntimeSocketHandler,
  RuntimeTlsOptions,
} from '../../../runtime/types/index.ts'
import {
  Dispatcher,
  type DispatcherEvents,
  type SocketData,
  type SocketOptions,
} from '../../dispatcher/index.ts'
import { ThreadPool } from '../../../threads/pool/index.ts'
import { AdmissionGate } from '../../gate/index.ts'
import {
  ServerChannel,
  type ServerChannelOptions,
} from '../../listener/channel/index.ts'
import { SecureDispatcher } from '../../secure/index.ts'
import { TcpThreadListener } from '../../threads/index.ts'
import { ListenerSlot } from '../slot/index.ts'
import type { TcpBindOptions } from '../tcp/index.ts'
import type { UnixBindOptions } from '../unix/index.ts'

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
   * Holds the connections on this many other threads, handlers stay on this one
   */
  readonly threads?: number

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

  /**
   * What to call a connection, or null for its address
   */
  readonly nameOf?: (channel: Channel) => string | null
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

    return ThreadPool.refusal(options.threads)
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
    const server = await this.bindSilently(address)
    News.shared.listener(server)
    return server
  }

  /**
   * Starts listening without telling tools
   * @param address TCP host and port, or a Unix socket path
   */
  public async bindSilently(address: BindOptions): Promise<ServerChannel> {
    const initializer = this.initializer
    if (initializer === null) throw new Error('Handler is not set')

    const children = new Set<Channel>()
    const gate = new AdmissionGate(this.serverSettings)
    const logger = this.childSettings.logger ?? new ConsoleLogger()
    const events: DispatcherEvents = {
      ...gate.events,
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
       * Notes a connection that never got going
       * @param err why it failed
       */
      failed: (err: Error): void => {
        logger.debug({ err }, 'Connection failed')
      },
      /**
       * Warns about options no channel can be built with
       * @param err what was thrown
       */
      unbuilt: (err: Error): void => {
        logger.warn({ err }, 'Channel was not built')
      },
    }
    const dispatcher = this.dispatcher(initializer, events)

    try {
      return await this.listen(
        address,
        dispatcher,
        children,
        gate.onRawConnection,
      )
    } catch (cause) {
      throw new Error('Bind failed', { cause })
    }
  }

  /**
   * Attaches the configured handshake timeout to TLS options
   * @param tls caller TLS configuration
   */
  private tlsWithTimeout(tls: RuntimeTlsOptions): RuntimeTlsOptions {
    if (tls.handshakeTimeout !== undefined) return tls

    const handshakeTimeout =
      this.serverSettings.handshakeTimeout ??
      ServerBootstrap.defaultHandshakeTimeout
    return {
      ...tls,
      /**
       * Maximum milliseconds for TLS handshaking
       */
      handshakeTimeout,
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
   * @param onRawConnection optional pre-handshake admission hook
   */
  private listen(
    address: BindOptions,
    dispatcher: Dispatcher,
    children: Set<Channel>,
    onRawConnection:
      ((remoteAddress: string) => (() => void) | false) | undefined,
  ): Promise<ServerChannel> {
    const socket = dispatcher.handler()
    if ('unix' in address) {
      return this.listenUnix(address, socket, children, onRawConnection)
    }

    return this.listenTcp(address, socket, children, onRawConnection)
  }

  /**
   * What the inspector shows about the server
   * @param listener holds its connections
   */
  private details(
    listener: RuntimeListener,
  ): Pick<ServerChannelOptions, 'nameOf' | 'threads'> {
    const { nameOf } = this.serverSettings
    const threads = (): readonly ProbedThread[] => listener.threads?.() ?? []
    return nameOf === undefined ? { threads } : { nameOf, threads }
  }

  /**
   * Logs listener faults where the channels log theirs
   */
  private faults(): (error: Error) => void {
    const logger = this.childSettings.logger ?? new ConsoleLogger()

    return (error: Error): void => {
      logger.warn({ err: error }, 'Listener failed')
    }
  }

  /**
   * Opens a listener on this thread or on others
   * @param options address and callbacks
   */
  private open(
    options: RuntimeListenOptions<SocketData>,
  ): Promise<RuntimeListener> {
    const { threads } = this.serverSettings
    if (threads === undefined) {
      return Runtime.current.listen<SocketData>(options)
    }

    return TcpThreadListener.open(options, {
      threads,
      /**
       * Bytes that may wait for a socket
       */
      maxPendingBytes:
        this.childSettings.maxPendingBytes ?? Channel.defaultMaxPendingBytes,
    })
  }

  /**
   * Opens a Unix domain socket listener
   * @param address socket file path
   * @param socket callbacks shared by accepted sockets
   * @param children shared with the returned ServerChannel
   * @param onRawConnection optional pre-handshake admission hook
   */
  private async listenUnix(
    address: UnixBindOptions,
    socket: RuntimeSocketHandler<SocketData>,
    children: Set<Channel>,
    onRawConnection:
      ((remoteAddress: string) => (() => void) | false) | undefined,
  ): Promise<ServerChannel> {
    const onError = this.faults()
    const initialTls = this.serverSettings.tls
    if (initialTls === undefined) {
      const listener = await this.open({
        /**
         * Socket file to create
         */
        unix: address.unix,
        /**
         * Callbacks shared by every accepted socket
         */
        socket,
        /**
         * Logs faults the listener has later on
         */
        onError,
      })
      return new ServerChannel(
        { unix: address.unix },
        children,
        (): void | Promise<void> => listener.stop(false),
        {
          ...this.details(listener),
          /**
           * Cuts off whoever is still connected
           */
          cut: (): void | Promise<void> => listener.stop(true),
        },
      )
    }

    const openUnix = (tls: RuntimeTlsOptions): Promise<RuntimeListener> =>
      this.open({
        /**
         * Socket file to create
         */
        unix: address.unix,
        /**
         * Callbacks shared by every accepted socket
         */
        socket,
        /**
         * Logs faults the listener has later on
         */
        onError,
        /**
         * Active TLS certificates
         */
        tls: this.tlsWithTimeout(tls),
        ...(onRawConnection === undefined ? {} : { onRawConnection }),
      })
    const initialListener = await openUnix(initialTls)
    const slot = new ListenerSlot(initialListener, initialTls, false, openUnix)
    return new ServerChannel(
      { unix: address.unix },
      children,
      (): void | Promise<void> => slot.stop(),
      {
        ...this.details(initialListener),
        /**
         * Cuts off whoever is still connected
         */
        cut: (): void | Promise<void> => slot.cut(),
        /**
         * Swaps the Unix listener with new certificates
         * @param tls replacement certificates
         */
        reloadTls: (tls: RuntimeTlsOptions): Promise<void> =>
          slot.reloadTls(tls),
      },
    )
  }

  /**
   * Opens a TCP listener
   * @param address interface and port to bind
   * @param socket callbacks shared by accepted sockets
   * @param children shared with the returned ServerChannel
   * @param onRawConnection optional pre-handshake admission hook
   */
  private async listenTcp(
    address: TcpBindOptions,
    socket: RuntimeSocketHandler<SocketData>,
    children: Set<Channel>,
    onRawConnection:
      ((remoteAddress: string) => (() => void) | false) | undefined,
  ): Promise<ServerChannel> {
    const onError = this.faults()
    const initialTls = this.serverSettings.tls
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
      /**
       * Logs faults the listener has later on
       */
      onError,
      ...(initialTls === undefined
        ? {}
        : { tls: this.tlsWithTimeout(initialTls) }),
      ...(onRawConnection === undefined ? {} : { onRawConnection }),
    }
    const listener = await this.open(settings)
    if (initialTls === undefined) {
      return new ServerChannel(
        { hostname: listener.hostname, port: listener.port },
        children,
        (): void | Promise<void> => listener.stop(false),
        {
          ...this.details(listener),
          /**
           * Cuts off whoever is still connected
           */
          cut: (): void | Promise<void> => listener.stop(true),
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
         * Logs faults the listener has later on
         */
        onError,
        /**
         * Replacement TLS certificates
         */
        tls: this.tlsWithTimeout(tls),
        ...(onRawConnection === undefined ? {} : { onRawConnection }),
      }
      return this.open(nextSettings)
    }
    const slot = new ListenerSlot(listener, initialTls, reusePort, openTcp)
    return new ServerChannel(
      { hostname: boundHostname, port: boundPort },
      children,
      (): void | Promise<void> => slot.stop(),
      {
        ...this.details(listener),
        /**
         * Cuts off whoever is still connected
         */
        cut: (): void | Promise<void> => slot.cut(),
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
