import { Channel, type ChannelOptions } from '../../channel/index.ts'
import { SocketTransport } from '../../channel/transport/index.ts'
import { ConsoleLogger, type Logger } from '../../logger/index.ts'
import type { Socket, SocketHandler } from 'bun'

/**
 * Your hook for adding handlers to each new channel, may be async
 */
export type Initializer = (channel: Channel) => void | Promise<void>

/**
 * What we stash on socket.data, undefined until open fires
 */
export type SocketData = Channel | undefined

/**
 * Channel options plus the TCP knobs a bootstrap applies
 */
export type SocketOptions = {
  /**
   * Turns Nagle off, defaults to true
   */
  readonly noDelay?: boolean

  /**
   * Turns on TCP keep-alive, off unless you ask
   */
  readonly keepAlive?: boolean

  /**
   * Milliseconds of silence before the connection is closed, off by default
   */
  readonly idleTimeout?: number
} & ChannelOptions

/**
 * How a dispatcher tells its bootstrap a connection worked or didn't
 */
export type DispatcherEvents = {
  /**
   * Runs on a fresh channel before setup
   * @param channel not active yet
   */
  accepted?(channel: Channel): void

  /**
   * Fires after the initializer has run and the channel is live
   * @param channel ready to use
   */
  opened(channel: Channel): void

  /**
   * Fires if we never got as far as an active channel
   * @param error connect error, close reason or setup failure
   */
  failed(error: Error): void

  /**
   * Gets a say before a channel is built, false turns the socket away
   * @param address the peer's IP
   */
  admit?(address: string): boolean

  /**
   * Fires once an admitted connection has gone
   * @param address the peer's IP, same as admit saw
   */
  release?(address: string): void
}

/**
 * Glue between Bun's socket callbacks and our channels
 * @class
 */
export class Dispatcher {
  /**
   * Run against every channel before it goes active
   */
  private readonly initializer: Initializer

  /**
   * Passed to each channel and used for noDelay and keepAlive
   */
  private readonly options: SocketOptions

  /**
   * Bootstrap's success and failure hooks
   */
  private readonly events: DispatcherEvents

  /**
   * Used when an initializer throws, defaults to the console
   */
  private readonly logger: Logger

  /**
   * One per bootstrap call, shared by every socket it opens
   * @param initializer adds handlers to each new channel
   * @param options socket and channel settings
   * @param events told when a channel opens or fails to
   */
  public constructor(
    initializer: Initializer,
    options: SocketOptions,
    events: DispatcherEvents,
  ) {
    this.initializer = initializer
    this.options = options
    this.events = events
    this.logger = options.logger ?? new ConsoleLogger()
  }

  /**
   * The callbacks object Bun.listen and Bun.connect want
   */
  public handler(): SocketHandler<SocketData> {
    return {
      /**
       * Plain Uint8Arrays, so every buffer in the pipeline has the same shape
       */
      binaryType: 'uint8array',
      /**
       * New socket, so build it a channel
       */
      open: (socket: Socket<SocketData>): void => {
        this.open(socket)
      },
      /**
       * Incoming bytes go to the channel's pipeline
       */
      data: (socket: Socket<SocketData>, bytes: Uint8Array): void => {
        void socket.data?.handleData(bytes)
      },
      /**
       * Socket has room again, so the channel can write what it held back
       */
      drain: (socket: Socket<SocketData>): void => {
        socket.data?.handleDrain()
      },
      /**
       * Socket errors end up in exceptionCaught
       */
      error: (socket: Socket<SocketData>, error: Error): void => {
        void socket.data?.handleError(error)
      },
      /**
       * Never connected at all
       */
      connectError: (socket: Socket<SocketData>, error: Error): void => {
        this.events.failed(error)
      },
      /**
       * Nothing happened for idleTimeout, so hang up
       */
      timeout: (socket: Socket<SocketData>): void => {
        void socket.data?.close()
      },
      /**
       * Counts as a failure if the channel never got built
       */
      close: (socket: Socket<SocketData>, error?: Error): void => {
        const channel = socket.data
        if (channel === undefined) {
          this.events.failed(error ?? new Error('Connection was closed'))
          return
        }

        if (error !== undefined) void channel.handleError(error)
        void channel.handleClose()
      },
    }
  }

  /**
   * Builds the channel, runs the initializer and closes it again if that throws
   * @param socket freshly opened by Bun
   */
  private open(socket: Socket<SocketData>): void {
    const address = socket.remoteAddress
    if (this.events.admit?.(address) === false) {
      socket.terminate()
      return
    }

    const channel = new Channel(new SocketTransport(socket), this.options)
    socket.data = channel
    this.events.accepted?.(channel)
    socket.setNoDelay(this.options.noDelay ?? true)
    if (this.options.keepAlive === true) socket.setKeepAlive(true)
    const idle = this.options.idleTimeout ?? 0
    if (idle > 0) socket.timeout(Math.max(1, Math.ceil(idle / 1000)))
    void channel.closed.then((): void => {
      this.events.release?.(address)
    })

    void channel.activate(this.initializer).then(
      (): void => {
        if (channel.isActive) this.events.opened(channel)
        else this.events.failed(new Error('Connection was closed'))
      },
      (error: unknown): void => {
        this.logger.warn(
          { err: error, channel: channel.id },
          'Channel setup failed',
        )
        void channel.close()
        this.events.failed(new Error('Channel setup failed', { cause: error }))
      },
    )
  }
}
