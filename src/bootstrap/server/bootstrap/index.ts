import type { Channel } from '../../../channel/index.ts'
import type { ChannelSetup } from '../../../channel/setup/index.ts'
import { ConsoleLogger } from '../../../logger/index.ts'
import { Runtime } from '../../../runtime/index.ts'
import type {
  RuntimeListenOptions,
  RuntimeListener,
  RuntimeSocketHandler,
  RuntimeTlsOptions,
} from '../../../runtime/types/index.ts'
import { Admission } from '../../admission/index.ts'
import {
  Dispatcher,
  type DispatcherEvents,
  type SocketData,
  type SocketOptions,
} from '../../dispatcher/index.ts'
import { ServerChannel } from '../../listener/channel/index.ts'
import { SecureDispatcher } from '../../secure/index.ts'
import type { BindOptions } from '../bind/index.ts'
import type { ServerOptions } from '../options/index.ts'
import { ListenerSlot } from '../slot/index.ts'
import type { TcpBindOptions } from '../tcp/index.ts'
import type { UnixBindOptions } from '../unix/index.ts'

/**
 * Dispatcher and raw pre-handshake admission callbacks
 */
type AdmissionHooks = {
  /**
   * Admission callbacks for the socket dispatcher
   */
  readonly events: Pick<DispatcherEvents, 'admit' | 'release'>

  /**
   * Pre-handshake admission hook for Node TLS servers
   */
  readonly onRawConnection?:
    ((remoteAddress: string) => (() => void) | false) | undefined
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
    const gate = this.admission()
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
       * A child that never got going has nothing to clean up
       */
      failed: (): void => {
        return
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
   * Admission hooks for connection limits and custom filters, or none
   */
  private admission(): AdmissionHooks {
    const maxTotal =
      this.serverSettings.maxConnections ?? Number.POSITIVE_INFINITY
    const maxPerAddress =
      this.serverSettings.maxConnectionsPerAddress ?? Number.POSITIVE_INFINITY
    const unlimited = Number.POSITIVE_INFINITY
    const filter = this.serverSettings.admit
    const hasTls = this.serverSettings.tls !== undefined
    if (
      maxTotal === unlimited &&
      maxPerAddress === unlimited &&
      filter === undefined
    ) {
      return { events: {} }
    }

    if (
      maxTotal === unlimited &&
      maxPerAddress === unlimited &&
      filter !== undefined
    ) {
      if (!hasTls) {
        return {
          events: {
            /**
             * Turns away peers rejected by the admission hook
             * @param address the peer's IP
             */
            admit: (address: string): boolean => filter(address),
          },
        }
      }

      const preAdmitted = new Map<string, number>()
      return {
        events: {
          /**
           * Reuses pre-handshake verdicts or runs the admission hook
           * @param address the peer's IP
           */
          admit: (address: string): boolean => {
            const pending = preAdmitted.get(address) ?? 0
            if (pending > 0) {
              if (pending === 1) preAdmitted.delete(address)
              else preAdmitted.set(address, pending - 1)
              return true
            }

            return filter(address)
          },
        },
        onRawConnection: (address: string): (() => void) | false => {
          if (!filter(address)) return false

          preAdmitted.set(address, (preAdmitted.get(address) ?? 0) + 1)
          let released = false
          return (): void => {
            if (released) return

            released = true
            const remaining = (preAdmitted.get(address) ?? 1) - 1
            if (remaining <= 0) preAdmitted.delete(address)
            else preAdmitted.set(address, remaining)
          }
        },
      }
    }

    const admission = new Admission(maxTotal, maxPerAddress)
    if (!hasTls) {
      return {
        events: {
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
        },
      }
    }

    const preAdmitted = new Map<string, number>()
    return {
      events: {
        /**
         * Reuses pre-handshake admission slots or enforces limits on open
         * @param address the peer's IP
         */
        admit: (address: string): boolean => {
          const pending = preAdmitted.get(address) ?? 0
          if (pending > 0) {
            if (pending === 1) preAdmitted.delete(address)
            else preAdmitted.set(address, pending - 1)
            return true
          }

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
      },
      onRawConnection: (address: string): (() => void) | false => {
        if (filter !== undefined && !filter(address)) return false
        if (!admission.admit(address)) return false

        preAdmitted.set(address, (preAdmitted.get(address) ?? 0) + 1)
        let released = false
        return (): void => {
          if (released) return

          released = true
          const remaining = (preAdmitted.get(address) ?? 1) - 1
          if (remaining <= 0) preAdmitted.delete(address)
          else preAdmitted.set(address, remaining)
          admission.release(address)
        }
      },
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
   * Logs listener faults where the channels log theirs
   */
  private faults(): (error: Error) => void {
    const logger = this.childSettings.logger ?? new ConsoleLogger()

    return (error: Error): void => {
      logger.warn({ err: error }, 'Listener failed')
    }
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
      const listener = await Runtime.current.listen<SocketData>({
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
         * Logs faults the listener has later on
         */
        onError,
        /**
         * Replacement TLS certificates
         */
        tls: this.tlsWithTimeout(tls),
        ...(onRawConnection === undefined ? {} : { onRawConnection }),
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
