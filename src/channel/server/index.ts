import type { SocketData } from '../../bootstrap/dispatcher/index.ts'
import type { Channel } from '../index.ts'
import { ShutdownEvent } from '../shutdown/index.ts'
import type { SocketListener } from 'bun'

/**
 * A TCP host and port, or a Unix socket path
 */
export type ServerAddress =
  | {
      /**
       * Interface we're listening on
       */
      readonly hostname: string
      /**
       * Actual port, useful when you asked for 0
       */
      readonly port: number
    }
  | {
      /**
       * Filesystem path of the Unix socket
       */
      readonly unix: string
    }

/**
 * Handle on a running server and every connection it has open
 * @class
 */
export class ServerChannel {
  /**
   * Resolves after close has finished shutting every child down
   */
  public readonly closed: Promise<void>

  /**
   * Bun's listener, stopped on close
   */
  private readonly listener: SocketListener<SocketData>

  /**
   * Address as it was when we bound
   */
  private readonly bound: ServerAddress

  /**
   * Every child the server has
   */
  private readonly children: Set<Channel>

  /**
   * Resolver behind closed
   */
  private readonly closing: PromiseWithResolvers<undefined>

  /**
   * Flipped by the first close call
   */
  private stopped: boolean

  /**
   * Built by ServerBootstrap once Bun is listening
   * @param listener what Bun's listen gave back
   * @param address where it ended up bound
   * @param children live set the dispatcher keeps up to date
   */
  public constructor(
    listener: SocketListener<SocketData>,
    address: ServerAddress,
    children: Set<Channel>,
  ) {
    this.listener = listener
    this.bound = address
    this.children = children
    this.closing = Promise.withResolvers<undefined>()
    this.closed = this.closing.promise
    this.stopped = false
  }

  /**
   * Either form, check for unix before reading host and port
   */
  public get address(): ServerAddress {
    return this.bound
  }

  /**
   * Throws on a Unix socket server
   */
  public get hostname(): string {
    if ('unix' in this.bound) throw new Error('Server has no hostname')

    return this.bound.hostname
  }

  /**
   * Throws on a Unix socket server
   */
  public get port(): number {
    if ('unix' in this.bound) throw new Error('Server has no port')

    return this.bound.port
  }

  /**
   * False as soon as close starts
   */
  public get isOpen(): boolean {
    return !this.stopped
  }

  /**
   * Copy of every current connection
   */
  public get channels(): readonly Channel[] {
    return [...this.children]
  }

  /**
   * Stops accepting, tells every channel, waits for them to close, then closes the rest
   * @param timeout how long channels get in milliseconds
   */
  public async shutdownGracefully(timeout = 10000): Promise<void> {
    if (this.stopped) return this.closed
    this.stopped = true

    this.listener.stop(false)
    const channels = [...this.children]
    const event = new ShutdownEvent(Date.now() + timeout)
    for (const channel of channels) {
      void channel.pipeline.fireUserEventTriggered(event)
    }

    const expiry = Promise.withResolvers<undefined>()
    const timer = setTimeout((): void => {
      expiry.resolve(undefined)
    }, timeout)
    await Promise.race([
      Promise.allSettled(
        channels.map((channel: Channel): Promise<void> => channel.closed),
      ),
      expiry.promise,
    ])
    clearTimeout(timer)

    await this.closeChildren()
    this.closing.resolve(undefined)
  }

  /**
   * Stops listening and waits for every connection to close, safe to call twice
   */
  public async close(): Promise<void> {
    if (this.stopped) return this.closed
    this.stopped = true

    this.listener.stop(false)
    await this.closeChildren()
    this.closing.resolve(undefined)
  }

  /**
   * Closes every child and waits
   */
  private async closeChildren(): Promise<void> {
    await Promise.allSettled(
      [...this.children].map((channel: Channel): Promise<void> =>
        channel.close().then((): Promise<void> => channel.closed),
      ),
    )
  }
}
