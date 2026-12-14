import { Channel, type ChannelOptions } from '../../channel/index.ts'
import { SocketTransport } from '../../channel/transport/index.ts'
import type {
  RuntimeSocket,
  RuntimeSocketHandler,
} from '../../runtime/types/index.ts'
import { FirstReadHandler } from '../deadline/index.ts'

/**
 * Your hook for adding handlers to each new channel, may be async
 */
export type Initializer = (channel: Channel) => void

/**
 * Kept on socket.data, or undefined before open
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

  /**
   * Milliseconds a new connection gets to send its first bytes, off by default
   */
  readonly firstReadTimeout?: number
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
   * Fires for a channel that never became active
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
 * Glue between runtime socket callbacks and channels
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
   * One per bootstrap call, shared by every socket it opens
   * @param initializer adds handlers to each new channel
   * @param options socket and channel settings
   * @param events hears about channels opening or failing
   */
  public constructor(
    initializer: Initializer,
    options: SocketOptions,
    events: DispatcherEvents,
  ) {
    const deadline = options.firstReadTimeout ?? 0

    this.initializer =
      deadline > 0
        ? (channel: Channel): void => {
            channel.pipeline.addFirst<FirstReadHandler>(
              FirstReadHandler.handlerName,
              new FirstReadHandler(deadline),
            )
            initializer(channel)
          }
        : initializer
    this.options = options
    this.events = events
  }

  /**
   * Socket callbacks passed to the runtime listener and client
   */
  public handler(): RuntimeSocketHandler<SocketData> {
    return {
      /**
       * Builds a channel for the new socket
       */
      open: (socket: RuntimeSocket<SocketData>): void => {
        this.open(socket)
      },
      /**
       * Incoming bytes go to the channel's pipeline
       */
      data: (socket: RuntimeSocket<SocketData>, bytes: Uint8Array): void => {
        socket.data?.receiveBytes(bytes)
      },
      /**
       * Socket has room again for held-back writes
       */
      drain: (socket: RuntimeSocket<SocketData>): void => {
        socket.data?.drained()
      },
      /**
       * Socket errors end up in exceptionCaught
       */
      error: (socket: RuntimeSocket<SocketData>, error: Error): void => {
        socket.data?.failed(error)
      },
      /**
       * Never connected at all
       */
      connectError: (socket: RuntimeSocket<SocketData>, error: Error): void => {
        this.events.failed(error)
      },
      /**
       * Closes an idle socket
       */
      timeout: (socket: RuntimeSocket<SocketData>): void => {
        void socket.data?.close()
      },
      /**
       * Counts as a failure if the channel never got built
       */
      close: (socket: RuntimeSocket<SocketData>, error?: Error): void => {
        this.close(socket, error)
      },
    }
  }

  /**
   * Builds the channel, runs the initializer and closes it again if that throws
   * @param socket freshly opened socket
   */
  protected open(socket: RuntimeSocket<SocketData>): void {
    const channel = this.prepare(socket)
    if (channel === null) return

    this.activate(channel)
  }

  /**
   * Admits the socket, builds its channel and applies socket options, or null
   * @param socket freshly opened socket
   */
  protected prepare(socket: RuntimeSocket<SocketData>): Channel | null {
    const address = socket.remoteAddress
    if (this.events.admit?.(address) === false) {
      socket.terminate()
      return null
    }

    let channel: Channel
    try {
      channel = new Channel(new SocketTransport(socket), this.options)
      socket.setNoDelay(this.options.noDelay ?? true)
      if (this.options.keepAlive === true) socket.setKeepAlive(true)

      const idle = this.options.idleTimeout ?? 0
      if (idle > 0) socket.timeout(Math.max(1, Math.ceil(idle / 1000)))

      socket.data = channel
      this.events.accepted?.(channel)
      if (this.events.release !== undefined) {
        void channel.closed.then((): void => {
          this.events.release?.(address)
        })
      }
    } catch (error) {
      socket.data = undefined
      this.events.release?.(address)
      socket.terminate()
      this.events.failed(
        error instanceof Error ? error : new Error('Channel setup failed'),
      )
      return null
    }

    return channel
  }

  /**
   * Activates a prepared channel and reports whether it opened
   * @param channel the prepared channel
   */
  protected activate(channel: Channel): void {
    channel.activate(this.initializer)
    if (channel.isActive) this.events.opened(channel)
    else this.events.failed(new Error('Channel setup failed'))
  }

  /**
   * Reports a connection failure before activation
   * @param error why the connection failed
   */
  protected fail(error: Error): void {
    this.events.failed(error)
  }

  /**
   * Ends the channel, or reports a socket that never got one
   * @param socket closed socket
   * @param error why it closed, if it failed
   */
  protected close(socket: RuntimeSocket<SocketData>, error?: Error): void {
    const channel = socket.data
    if (channel === undefined) {
      this.events.failed(error ?? new Error('Connection was closed'))
      return
    }

    if (error !== undefined) channel.failed(error)
    channel.ended()
  }
}
