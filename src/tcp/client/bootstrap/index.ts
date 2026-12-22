import type { Channel } from '../../../channel/index.ts'
import type { ChannelSetup } from '../../../channel/setup/index.ts'
import { Runtime } from '../../../runtime/index.ts'
import type {
  RuntimeSocket,
  RuntimeTlsOptions,
} from '../../../runtime/types/index.ts'
import {
  Dispatcher,
  type SocketData,
  type SocketOptions,
} from '../../dispatcher/index.ts'
import { ConnectAttempt } from '../attempt/index.ts'
import type { ConnectOptions } from '../connect/index.ts'

/**
 * Per-call options for Bootstrap.connect
 */
export type ConnectCallOptions = {
  /**
   * Cancels the pending connect if aborted
   */
  readonly signal?: AbortSignal

  /**
   * Runs on the channel ahead of the handler
   */
  readonly before?: ChannelSetup
}

/**
 * Socket settings for a client, TLS included
 */
export type ClientOptions = {
  /**
   * TLS settings, true for runtime defaults
   */
  readonly tls?: RuntimeTlsOptions | boolean

  /**
   * Milliseconds to wait for the connection to open, off by default
   */
  readonly connectTimeout?: number
} & SocketOptions

/**
 * Builder for outgoing connections
 * @class
 */
export class Bootstrap {
  /**
   * Builds the channel's pipeline, or null
   */
  private initializer: ChannelSetup | null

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
   * Builds each connection's pipeline
   * @param setup adds the handlers
   */
  public handler(setup: ChannelSetup): this {
    this.initializer = setup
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
   * @param options abort signal, pre-handler setup or null
   */
  public async connect(
    address: ConnectOptions,
    options: ConnectCallOptions | ChannelSetup | null = null,
  ): Promise<Channel> {
    const handler = this.initializer
    if (handler === null) throw new Error('Handler is not set')

    const timeout = this.settings.connectTimeout ?? 0
    if (!Number.isFinite(timeout) || timeout < 0) {
      throw new RangeError('Connect timeout is invalid')
    }

    const before =
      typeof options === 'function' ? options : (options?.before ?? null)
    const signal = typeof options === 'function' ? undefined : options?.signal
    if (signal?.aborted === true) {
      throw new Error('Connect aborted', { cause: signal.reason })
    }

    const initializer =
      before === null ? handler : Bootstrap.chain(before, handler)

    const attempt = new ConnectAttempt(timeout, signal)
    const dispatcher = new Dispatcher(
      initializer,
      this.settings,
      attempt.events,
    )

    try {
      attempt.follow(this.open(address, dispatcher, attempt.abandoned))
    } catch (cause) {
      attempt.fail(cause)
    }

    return await attempt.channel
  }

  /**
   * One setup that runs two in order
   * @param first runs ahead
   * @param second runs after it
   */
  private static chain(
    first: ChannelSetup,
    second: ChannelSetup,
  ): ChannelSetup {
    return (channel: Channel): void => {
      first(channel)
      second(channel)
    }
  }

  /**
   * Connects via the active runtime for a TCP or Unix address
   * @param address TCP host and port, or a Unix socket path
   * @param dispatcher turns socket callbacks into channel events
   * @param signal gives up on the connection
   */
  private open(
    address: ConnectOptions,
    dispatcher: Dispatcher,
    signal: AbortSignal,
  ): Promise<RuntimeSocket<SocketData>> {
    const tlsSetting = this.settings.tls
    const tls =
      tlsSetting === undefined || tlsSetting === false
        ? {}
        : { tls: tlsSetting === true ? {} : tlsSetting }

    if ('unix' in address) {
      return Runtime.current.connect<SocketData>({
        /**
         * Socket file to connect to
         */
        unix: address.unix,
        /**
         * Callbacks for this socket
         */
        socket: dispatcher.handler(),
        /**
         * Gives up on the connection
         */
        signal,
        ...tls,
      })
    }

    return Runtime.current.connect<SocketData>({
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
      /**
       * Gives up on the connection
       */
      signal,
      ...tls,
    })
  }
}
