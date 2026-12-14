import {
  Dispatcher,
  type SocketData,
  type SocketOptions,
} from '../dispatcher/index.ts'
import type { Channel } from '../../channel/index.ts'
import type { ChannelSetup } from '../../channel/setup/index.ts'
import { Runtime } from '../../runtime/index.ts'
import type {
  RuntimeSocket,
  RuntimeTimeout,
  RuntimeTlsOptions,
} from '../../runtime/types/index.ts'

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

    const opening = Promise.withResolvers<Channel>()
    void opening.promise.catch((): undefined => undefined)

    let settled = false
    let aborted = false
    let socket: RuntimeSocket<SocketData> | null = null
    let timer: RuntimeTimeout | null = null
    let onAbort: (() => void) | null = null

    const clear = (): void => {
      if (timer !== null) {
        clearTimeout(timer)
        timer = null
      }

      if (signal !== undefined && onAbort !== null) {
        signal.removeEventListener('abort', onAbort)
        onAbort = null
      }
    }

    const cancel = (error: Error): void => {
      if (settled) return

      settled = true
      aborted = true
      clear()
      if (socket !== null) {
        if (socket.data !== undefined) void socket.data.close()
        else socket.terminate()
      }

      opening.reject(error)
    }

    if (timeout > 0) {
      timer = setTimeout((): void => {
        cancel(new Error('Connect timed out'))
      }, timeout)
      timer.unref()
    }

    if (signal !== undefined) {
      onAbort = (): void => {
        cancel(new Error('Connect aborted', { cause: signal.reason }))
      }
      signal.addEventListener('abort', onAbort, {
        /**
         * Fires at most once
         */
        once: true,
      })
    }

    const dispatcher = new Dispatcher(initializer, this.settings, {
      /**
       * Hands the live channel back to connect
       * @param channel the new connection
       */
      opened: (channel: Channel): void => {
        if (aborted) {
          void channel.close()
          return
        }

        if (settled) return
        settled = true
        clear()
        opening.resolve(channel)
      },
      /**
       * Turns a socket or setup failure into a rejected connect
       * @param cause what went wrong
       */
      failed: (cause: Error): void => {
        if (settled) return

        settled = true
        clear()
        opening.reject(new Error('Connection failed', { cause }))
      },
    })

    let pending: Promise<RuntimeSocket<SocketData>>
    try {
      pending = this.open(address, dispatcher)
    } catch (cause) {
      settled = true
      clear()
      throw new Error('Connection failed', { cause })
    }

    pending.then(
      (opened: RuntimeSocket<SocketData>): void => {
        socket = opened
        if (aborted) opened.terminate()
      },
      (cause: unknown): void => {
        if (settled) return

        settled = true
        clear()
        opening.reject(new Error('Connection failed', { cause }))
      },
    )

    return await opening.promise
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
   */
  private open(
    address: ConnectOptions,
    dispatcher: Dispatcher,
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
      ...tls,
    })
  }
}
