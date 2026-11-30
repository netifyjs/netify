import type { Socket, TLSOptions } from 'bun'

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

/**
 * Connect over TCP
 */
export type TcpConnectOptions = {
  /**
   * Host name or IP of the server
   */
  readonly hostname: string

  /**
   * Server port
   */
  readonly port: number
}

/**
 * Connect to a Unix domain socket
 */
export type UnixConnectOptions = {
  /**
   * Filesystem path of the server socket
   */
  readonly unix: string
}

/**
 * Either a TCP or a Unix target
 */
export type ConnectOptions = TcpConnectOptions | UnixConnectOptions

/**
 * Socket settings for a client, TLS included
 */
export type ClientOptions = {
  /**
   * TLS settings, true for Bun's defaults
   */
  readonly tls?: TLSOptions | boolean
} & SocketOptions

/**
 * Builder for outgoing connections
 * @class
 */
export class Bootstrap {
  /**
   * Null until handler is called, connect refuses to run without it
   */
  private initializer: ChannelInitializer | null

  /**
   * Settings each connection gets
   */
  private settings: ClientOptions

  /**
   * Starts with no handler and default settings
   */
  public constructor() {
    this.initializer = null
    this.settings = {}
  }

  /**
   * Adds this handler to each connection, usually a ChannelInitializer
   * @param handler an initializer, or any handler that's safe to share
   */
  public handler<T extends ChannelHandler>(handler: T): this

  /**
   * Runs this against each connection to build its pipeline
   * @param setup adds the handlers, may be async
   */
  public handler(setup: ChannelSetup): this

  /**
   * Remembers how to set up each connection
   * @param handler an initializer, a handler or a setup function
   */
  public handler(handler: ChannelHandler | ChannelSetup): this {
    this.initializer = ChannelInitializer.of<Channel>(handler)
    return this
  }

  /**
   * Settings for each connection, like TLS, noDelay and water marks
   * @param options replaces anything set before
   */
  public options(options: ClientOptions): this {
    this.settings = options
    return this
  }

  /**
   * Opens a connection, resolving once the channel is active
   * @param address TCP host and port, or a Unix socket path
   */
  public async connect(address: ConnectOptions): Promise<Channel> {
    const initializer = this.initializer
    if (initializer === null) throw new Error('Handler is not set')

    const opening = Promise.withResolvers<Channel>()
    void opening.promise.catch((): undefined => undefined)
    const dispatcher = new Dispatcher(
      (channel: Channel): void | Promise<void> =>
        initializer.initialize(channel),
      this.settings,
      {
        /**
         * Hands the live channel back to connect
         * @param channel the new connection
         */
        opened: (channel: Channel): void => {
          opening.resolve(channel)
        },
        /**
         * Turns a socket or setup failure into a rejected connect
         * @param cause what went wrong
         */
        failed: (cause: Error): void => {
          opening.reject(new Error('Connection failed', { cause }))
        },
      },
    )

    try {
      await this.open(address, dispatcher)
    } catch (cause) {
      throw new Error('Connection failed', { cause })
    }

    return opening.promise
  }

  /**
   * Calls Bun.connect for whichever kind of address we got
   * @param address TCP host and port, or a Unix socket path
   * @param dispatcher turns socket callbacks into channel events
   */
  private open(
    address: ConnectOptions,
    dispatcher: Dispatcher,
  ): Promise<Socket<SocketData>> {
    const tls =
      this.settings.tls === undefined ? {} : { tls: this.settings.tls }

    if ('unix' in address) {
      return Bun.connect<SocketData>({
        /**
         * Socket file to connect to
         */
        unix: address.unix,
        /**
         * Callbacks for this socket
         */
        socket: dispatcher.handler(),
        ...tls,
      })
    }

    return Bun.connect<SocketData>({
      /**
       * Server host
       */
      hostname: address.hostname,
      /**
       * Server port
       */
      port: address.port,
      /**
       * Callbacks for this socket
       */
      socket: dispatcher.handler(),
      ...tls,
    })
  }
}
