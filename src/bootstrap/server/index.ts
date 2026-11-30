import type { SocketListener, TCPSocketListenOptions, TLSOptions } from 'bun'

import {
  Dispatcher,
  type SocketData,
  type SocketOptions,
} from '../dispatcher/index.ts'
import type { Channel } from '../../channel/index.ts'
import type { ChannelHandler } from '../../channel/handler/index.ts'
import {
  ChannelInitializer,
  type ChannelSetup,
} from '../../channel/initializer/index.ts'
import { ServerChannel } from '../../channel/server/index.ts'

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
  readonly tls?: TLSOptions

  /**
   * Lets several processes share the port, which is what Cluster relies on
   */
  readonly reusePort?: boolean

  /**
   * Open connections allowed at once, extras get hung up on straight away
   */
  readonly maxConnections?: number

  /**
   * Open connections allowed from one IP, stops a single host hogging the server
   */
  readonly maxConnectionsPerAddress?: number
}

/**
 * Bun accepts reusePort but its types don't list it yet
 */
type SharedListenOptions = TCPSocketListenOptions<SocketData> & {
  /**
   * Same as ServerOptions.reusePort
   */
  readonly reusePort?: boolean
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
   * Null until childHandler is called, bind refuses to run without it
   */
  private initializer: ChannelInitializer | null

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
   * Adds this handler to every accepted channel, usually a ChannelInitializer
   * @param handler an initializer, or any handler that's safe to share
   */
  public childHandler<T extends ChannelHandler>(handler: T): this

  /**
   * Runs this against every accepted channel to build its pipeline
   * @param setup adds the handlers, may be async
   */
  public childHandler(setup: ChannelSetup): this

  /**
   * Remembers how to set up each accepted channel
   * @param handler an initializer, a handler or a setup function
   */
  public childHandler(handler: ChannelHandler | ChannelSetup): this {
    this.initializer = ChannelInitializer.of<Channel>(handler)
    return this
  }

  /**
   * Settings for the listening socket, like TLS and port sharing
   * @param options replaces anything set before
   */
  public options(options: ServerOptions): this {
    this.serverSettings = options
    return this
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
  public bind(address: BindOptions): Promise<ServerChannel> {
    const initializer = this.initializer
    if (initializer === null) {
      return Promise.reject(new Error('Handler is not set'))
    }

    const children = new Set<Channel>()
    const perAddress = new Map<string, number>()
    const maxTotal =
      this.serverSettings.maxConnections ?? Number.POSITIVE_INFINITY
    const maxPerAddress =
      this.serverSettings.maxConnectionsPerAddress ?? Number.POSITIVE_INFINITY
    let open = 0
    const dispatcher = new Dispatcher(
      (channel: Channel): void | Promise<void> =>
        initializer.initialize(channel),
      this.childSettings,
      {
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
        /**
         * Turns away connections past the overall or per IP limit
         * @param address the peer's IP
         */
        admit: (address: string): boolean => {
          const fromAddress = perAddress.get(address) ?? 0
          if (open >= maxTotal || fromAddress >= maxPerAddress) return false

          open += 1
          perAddress.set(address, fromAddress + 1)
          return true
        },
        /**
         * Frees the slot an admitted connection held
         * @param address the peer's IP
         */
        release: (address: string): void => {
          open -= 1
          const left = (perAddress.get(address) ?? 1) - 1
          if (left <= 0) perAddress.delete(address)
          else perAddress.set(address, left)
        },
      },
    )

    let server: ServerChannel
    try {
      server = this.listen(address, dispatcher, children)
    } catch (cause) {
      return Promise.reject(new Error('Bind failed', { cause }))
    }

    return Promise.resolve(server)
  }

  /**
   * Calls Bun.listen for whichever kind of address we got
   * @param address TCP host and port, or a Unix socket path
   * @param dispatcher turns socket callbacks into channel events
   * @param children shared with the ServerChannel we hand back
   */
  private listen(
    address: BindOptions,
    dispatcher: Dispatcher,
    children: Set<Channel>,
  ): ServerChannel {
    const tls =
      this.serverSettings.tls === undefined
        ? {}
        : { tls: this.serverSettings.tls }

    if ('unix' in address) {
      const listener: SocketListener<SocketData> = Bun.listen<SocketData>({
        /**
         * Socket file to create
         */
        unix: address.unix,
        /**
         * Callbacks shared by every accepted socket
         */
        socket: dispatcher.handler(),
        ...tls,
      })
      return new ServerChannel(listener, { unix: address.unix }, children)
    }

    const settings: SharedListenOptions = {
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
      reusePort: this.serverSettings.reusePort ?? false,
      /**
       * Callbacks shared by every accepted socket
       */
      socket: dispatcher.handler(),
      ...tls,
    }
    const listener = Bun.listen<SocketData>(settings)
    return new ServerChannel(
      listener,
      { hostname: listener.hostname, port: listener.port },
      children,
    )
  }
}
