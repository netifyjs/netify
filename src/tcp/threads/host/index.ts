import type { ByteBuf } from '../../../buffer/index.ts'
import { Runtime } from '../../../runtime/index.ts'
import type {
  RuntimeListenOptions,
  RuntimeListener,
  RuntimeRawConnection,
  RuntimeSocket,
  RuntimeSocketHandler,
  RuntimeTlsOptions,
  RuntimeWorkerChannel,
} from '../../../runtime/types/index.ts'
import { ThreadError } from '../../../threads/error/index.ts'
import { ThreadHost } from '../../../threads/host/index.ts'
import { ThreadKind } from '../../../threads/kind/index.ts'
import type { ThreadStart } from '../../../threads/start/index.ts'
import { ListenerSlot } from '../../server/slot/index.ts'
import { TcpThreadClient, type TcpThreadState } from '../client/index.ts'
import type { TcpThreadSetup } from '../setup/index.ts'

/**
 * Holds TCP sockets for a server on the main thread
 * @class
 */
export class TcpThreadHost extends ThreadHost<TcpThreadSetup> {
  /**
   * Open sockets by id
   */
  private readonly clients: Map<number, TcpThreadClient>

  /**
   * Connections that are starting TLS
   */
  private readonly raw: Map<number, RuntimeRawConnection>

  /**
   * The listener, or null
   */
  private listener: RuntimeListener | null

  /**
   * Swaps the listener's certificates, or null without TLS
   */
  private slot: ListenerSlot | null

  /**
   * @param channel way to the main thread
   * @param start shared memory to use
   */
  public constructor(channel: RuntimeWorkerChannel, start: ThreadStart) {
    super(channel, start, true)

    this.clients = new Map<number, TcpThreadClient>()
    this.raw = new Map<number, RuntimeRawConnection>()
    this.listener = null
    this.slot = null
  }

  /**
   * Starts listening, or swaps certificates
   * @param setup address, certificates and limits
   */
  protected async listen(setup: TcpThreadSetup): Promise<void> {
    if (this.listener !== null) {
      if (setup.tls !== undefined) await this.swap(setup.tls)

      this.confirm(this.listener.hostname, this.listener.port)
      return
    }

    const socket = this.handler(setup)
    const open = (
      tls: RuntimeTlsOptions | undefined,
      port: number,
    ): Promise<RuntimeListener> =>
      Runtime.current.listen<TcpThreadState>(
        this.options(setup, socket, tls, port),
      )
    const listener = await open(setup.tls, setup.port)

    this.listener = listener
    if (setup.tls !== undefined) {
      this.slot = new ListenerSlot(
        listener,
        setup.tls,
        setup.unix === null,
        (tls: RuntimeTlsOptions): Promise<RuntimeListener> =>
          open(tls, listener.port),
      )
    }

    this.confirm(listener.hostname, listener.port)
  }

  /**
   * Handles one record
   * @param kind what it means
   * @param id socket or raw connection it's about
   * @param size bytes that follow
   * @param batch positioned at those bytes
   */
  protected receive(
    kind: number,
    id: number,
    size: number,
    batch: ByteBuf,
  ): void {
    if (kind === ThreadKind.stop) {
      this.stop()
      return
    }

    if (kind === ThreadKind.cut) {
      this.raw.get(id)?.cut()
      return
    }

    const client = this.clients.get(id)
    if (client === undefined) return

    switch (kind) {
      case ThreadKind.binary:
        this.lend(client)
        client.send(batch, size)
        return
      case ThreadKind.end:
        client.end()
        return
      case ThreadKind.terminate:
        client.socket.terminate()
        return
      case ThreadKind.check:
        this.check(id, client.outbound)
        return
      case ThreadKind.pause:
        client.pause()
        return
      case ThreadKind.resume:
        client.resume()
        return
      case ThreadKind.noDelay:
        client.socket.setNoDelay(batch.readUint32() === 1)
        return
      case ThreadKind.keepAlive:
        client.socket.setKeepAlive(batch.readUint32() === 1)
        return
      case ThreadKind.idle:
        client.socket.timeout(batch.readUint32())
    }
  }

  /**
   * Stops accepting
   */
  private stop(): void {
    if (this.slot === null) void this.listener?.stop(false)
    else void this.slot.stop()

    this.outbox.signal(ThreadKind.stop, 0)
  }

  /**
   * Swaps certificates
   * @param tls replacement certificates
   */
  private async swap(tls: RuntimeTlsOptions): Promise<void> {
    try {
      await this.slot?.reloadTls(tls)
    } catch (error) {
      throw error instanceof Error && error.cause !== undefined
        ? error.cause
        : error
    }
  }

  /**
   * What the runtime needs to listen
   * @param setup address and limits
   * @param socket callbacks for every socket
   * @param tls certificates, if any
   * @param port port to bind
   */
  private options(
    setup: TcpThreadSetup,
    socket: RuntimeSocketHandler<TcpThreadState>,
    tls: RuntimeTlsOptions | undefined,
    port: number,
  ): RuntimeListenOptions<TcpThreadState> {
    const shared = {
      socket,
      /**
       * Passes a fault on
       * @param error what went wrong
       */
      onError: (error: Error): void => {
        this.fault(error)
      },
      ...(tls === undefined ? {} : { tls }),
      ...(setup.gated ? { onRawConnection: this.admit.bind(this) } : {}),
    }

    return setup.unix === null
      ? { hostname: setup.hostname, port, reusePort: true, ...shared }
      : { unix: setup.unix, ...shared }
  }

  /**
   * Has the main thread check a connection that's starting TLS
   * @param address peer IP
   * @param raw the connection
   */
  private admit(address: string, raw: RuntimeRawConnection): () => void {
    const id = this.claim(this.raw)

    this.raw.set(id, raw)
    this.outbox.text(ThreadKind.raw, id, address)
    raw.onClose((): void => {
      this.raw.delete(id)
      this.outbox.signal(ThreadKind.gone, id)
    })
    raw.onOpen?.((): void => {
      this.outbox.signal(ThreadKind.taken, id)
    })

    return (): void => {
      this.outbox.signal(ThreadKind.freed, id)
    }
  }

  /**
   * Callbacks wired to the main thread
   * @param setup what may wait for each socket
   */
  private handler(setup: TcpThreadSetup): RuntimeSocketHandler<TcpThreadState> {
    const limits = ThreadHost.limits(setup)
    const { outbox } = this

    return {
      /**
       * Tells the main thread about a new socket
       * @param socket the socket
       */
      open: (socket: RuntimeSocket<TcpThreadState>): void => {
        const id = this.claim(this.clients)
        const client = new TcpThreadClient(id, socket, limits, outbox)

        socket.data = client
        this.clients.set(id, client)
        outbox
          .begin(ThreadKind.open, id)
          .writeUint16(TcpThreadHost.portOf(socket))
          .writeString(TcpThreadHost.addressOf(socket))
        outbox.commit()
      },
      /**
       * Passes bytes on
       * @param socket the socket
       * @param bytes what arrived
       */
      data: (
        socket: RuntimeSocket<TcpThreadState>,
        bytes: Uint8Array,
      ): void => {
        const client = socket.data
        if (client === undefined) return

        outbox.bytes(ThreadKind.binary, client.id, bytes)
        this.restrain(client)
      },
      /**
       * Sends what waited
       * @param socket the socket
       */
      drain: (socket: RuntimeSocket<TcpThreadState>): void => {
        socket.data?.drain()
      },
      /**
       * Passes an error on
       * @param socket the socket
       * @param error what went wrong
       */
      error: (socket: RuntimeSocket<TcpThreadState>, error: Error): void => {
        if (socket.data === undefined) return

        outbox.text(
          ThreadKind.error,
          socket.data.id,
          ThreadError.shared.encode(error),
        )
      },
      /**
       * Says that it was silent for too long
       * @param socket the socket
       */
      timeout: (socket: RuntimeSocket<TcpThreadState>): void => {
        if (socket.data !== undefined) {
          outbox.signal(ThreadKind.timeout, socket.data.id)
        }
      },
      /**
       * Passes the end of a handshake on
       * @param socket the socket
       * @param success whether it worked
       * @param error why it didn't, or null
       */
      handshake: (
        socket: RuntimeSocket<TcpThreadState>,
        success: boolean,
        error: Error | null,
      ): void => {
        outbox
          .begin(ThreadKind.handshake, socket.data?.id ?? 0)
          .writeUint8(success ? 1 : 0)
          .writeString(ThreadError.shared.encode(error))
        outbox.commit()
        if (socket.data === undefined) socket.terminate()
      },
      /**
       * Tells the main thread it closed
       * @param socket the socket
       * @param error what closed it, if anything
       */
      close: (socket: RuntimeSocket<TcpThreadState>, error?: Error): void => {
        const client = socket.data
        if (client === undefined) return

        client.ended()
        this.drop(client)
        this.clients.delete(client.id)
        outbox.text(
          ThreadKind.close,
          client.id,
          ThreadError.shared.encode(error),
        )
      },
    }
  }

  /**
   * Peer port, 0 on a Unix socket
   * @param socket the socket
   */
  private static portOf(socket: RuntimeSocket<TcpThreadState>): number {
    const port: unknown = socket.remotePort
    return typeof port === 'number' ? port : 0
  }

  /**
   * Peer IP, empty on a Unix socket
   * @param socket the socket
   */
  private static addressOf(socket: RuntimeSocket<TcpThreadState>): string {
    const address: unknown = socket.remoteAddress
    return typeof address === 'string' ? address : ''
  }
}
