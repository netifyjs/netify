import type { ProbedThread } from '../../../inspection/thread/index.ts'
import { Runtime } from '../../../runtime/index.ts'
import type {
  RuntimeListenOptions,
  RuntimeListener,
  RuntimeSocket,
  RuntimeThread,
  RuntimeTlsOptions,
} from '../../../runtime/types/index.ts'
import type { ThreadLinkEvents } from '../../../threads/link/index.ts'
import { ThreadPool } from '../../../threads/pool/index.ts'
import type { SocketData } from '../../dispatcher/index.ts'
import { type TcpThreadGate, TcpThreadLink } from '../link/index.ts'
import type { TcpThreadSetup } from '../setup/index.ts'

/**
 * How many threads and what each socket may hold
 */
export type TcpThreadLimits = {
  /**
   * Threads holding the connections
   */
  readonly threads: number

  /**
   * Bytes that may wait for one socket
   */
  readonly maxPendingBytes: number
}

/**
 * TCP listener whose connections live on other threads
 * @class
 */
export class TcpThreadListener implements RuntimeListener {
  /**
   * Swaps certificates, or undefined for a plain listener
   */
  public readonly reloadTls:
    ((tls: RuntimeTlsOptions) => Promise<void>) | undefined

  /**
   * The threads
   */
  private readonly pool: ThreadPool<TcpThreadSetup, TcpThreadLink>

  /**
   * @param options address and callbacks
   * @param limits threads and what each socket may hold
   */
  private constructor(
    options: RuntimeListenOptions<SocketData>,
    limits: TcpThreadLimits,
  ) {
    const gate: TcpThreadGate | null = options.onRawConnection ?? null

    this.pool = new ThreadPool<TcpThreadSetup, TcpThreadLink>({
      /**
       * A Unix socket can't be shared
       */
      threads: 'unix' in options ? 1 : limits.threads,
      /**
       * What each one starts with
       */
      setup: {
        /**
         * Interface to bind
         */
        hostname: 'unix' in options ? '' : (options.hostname ?? '0.0.0.0'),
        /**
         * Port to bind, 0 for any
         */
        port: 'unix' in options ? 0 : options.port,
        /**
         * Unix socket, or null
         */
        unix: 'unix' in options ? options.unix : null,
        ...(options.tls === undefined ? {} : { tls: options.tls }),
        /**
         * Whether connections are checked before TLS starts
         */
        gated: gate !== null,
        /**
         * Bytes that may wait for one socket
         */
        maxPendingBytes: limits.maxPendingBytes,
      },
      /**
       * Wires a new thread up
       * @param thread the thread
       * @param events who its link reports to
       */
      connect: (
        thread: RuntimeThread,
        events: ThreadLinkEvents,
      ): TcpThreadLink =>
        new TcpThreadLink(thread, events, options.socket, gate),
      /**
       * Passes a fault on
       * @param error what went wrong
       */
      failed: (error: unknown): void => {
        options.onError?.(
          error instanceof Error ? error : new Error(String(error)),
        )
      },
    })
    this.reloadTls =
      options.tls === undefined
        ? undefined
        : (tls: RuntimeTlsOptions): Promise<void> => this.pool.swap(tls)
  }

  /**
   * Starts the threads and waits for them to listen
   * @param options address and callbacks
   * @param limits threads and what each socket may hold
   */
  public static async open(
    options: RuntimeListenOptions<SocketData>,
    limits: TcpThreadLimits,
  ): Promise<TcpThreadListener> {
    if (!('unix' in options) && options.reusePort !== true) {
      await TcpThreadListener.claim(options.hostname, options.port)
    }

    const listener = new TcpThreadListener(options, limits)
    await listener.pool.start()
    return listener
  }

  /**
   * Throws if somebody else has the port
   * @param hostname interface to bind, or all of them
   * @param port port to bind
   */
  public static async claim(
    hostname: string | undefined,
    port: number,
  ): Promise<void> {
    if (port === 0) return

    const listener = await Runtime.current.listen({
      /**
       * Same interface the threads will use
       */
      hostname: hostname ?? '0.0.0.0',
      /**
       * Same port as well
       */
      port,
      /**
       * Nobody is meant to get in yet
       */
      socket: {
        /**
         * Turns early connections away
         * @param socket the connection
         */
        open: (socket: RuntimeSocket): void => {
          socket.terminate()
        },
      },
    })
    void listener.stop(true)
  }

  /**
   * Bound interface
   */
  public get hostname(): string {
    return this.pool.hostname
  }

  /**
   * Bound port
   */
  public get port(): number {
    return this.pool.port
  }

  /**
   * How each thread is doing
   */
  public threads(): readonly ProbedThread[] {
    return this.pool.read(true)
  }

  /**
   * Stops accepting and settles once the threads are gone
   * @param closeActiveConnections cut open sockets off as well
   */
  public stop(closeActiveConnections = false): Promise<void> {
    return this.pool.stop(closeActiveConnections)
  }
}
