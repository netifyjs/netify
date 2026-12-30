import { ByteBuf } from '../../../buffer/index.ts'
import { CloseWebSocketFrame } from '../../../codec/websocket/frame/close/index.ts'
import { PingWebSocketFrame } from '../../../codec/websocket/frame/ping/index.ts'
import { PongWebSocketFrame } from '../../../codec/websocket/frame/pong/index.ts'
import { Runtime } from '../../../runtime/index.ts'
import type {
  RuntimeWebSocket,
  RuntimeWebSocketServer,
  RuntimeWorkerChannel,
} from '../../../runtime/types/index.ts'
import { WebSocketOutbound } from '../../outbound/writer/index.ts'
import { type TopicPublisher, WebSocketTopics } from '../../topics/index.ts'
import { ThreadHost } from '../../../threads/host/index.ts'
import { ThreadInbox } from '../../../threads/inbox/index.ts'
import { ThreadKind } from '../../../threads/kind/index.ts'
import type { ThreadStart } from '../../../threads/start/index.ts'
import {
  WebSocketThreadClient,
  type WebSocketThreadState,
} from '../client/index.ts'
import type { WebSocketThreadSetup } from '../setup/index.ts'
import type { WebSocketThreadUpgrade } from '../upgrade/index.ts'

/**
 * The main thread's decision on a request
 */
type Verdict =
  | {
      /**
       * Extra headers for the 101
       */
      readonly headers: [string, string][]
    }
  | {
      /**
       * HTTP status to answer with
       */
      readonly status: number
    }

/**
 * Holds WebSockets for a server on the main thread
 * @class
 */
export class WebSocketThreadHost extends ThreadHost<WebSocketThreadSetup> {
  /**
   * Longest a client may take to read its answer, in ms
   */
  private static readonly grace: number = 1000

  /**
   * Open sockets by id
   */
  private readonly clients: Map<number, WebSocketThreadClient>

  /**
   * Requests waiting for a verdict
   */
  private readonly requests: Map<number, (verdict: Verdict) => void>

  /**
   * Answers to requests that aren't out yet
   */
  private readonly answers: Set<Promise<Response | undefined>>

  /**
   * The server, or null
   */
  private server: RuntimeWebSocketServer<WebSocketThreadState> | null

  /**
   * Topics of its clients, or null
   */
  private topics: WebSocketTopics | null

  /**
   * @param channel way to the main thread
   * @param start shared memory to use
   */
  public constructor(channel: RuntimeWorkerChannel, start: ThreadStart) {
    super(channel, start, true)

    this.clients = new Map<number, WebSocketThreadClient>()
    this.requests = new Map<number, (verdict: Verdict) => void>()
    this.answers = new Set<Promise<Response | undefined>>()
    this.server = null
    this.topics = null
  }

  /**
   * Starts the server, or swaps its certificates
   * @param setup address, certificates and limits
   */
  protected async listen(setup: WebSocketThreadSetup): Promise<void> {
    const previous = this.server
    if (previous?.reloadTls !== undefined && setup.tls !== undefined) {
      await previous.reloadTls(setup.tls)
      this.confirm(previous.hostname, previous.port)
      return
    }

    const topics = (this.topics ??= new WebSocketTopics(
      setup.parkLimit,
      WebSocketOutbound.settle,
      setup.backpressureLimit,
    ))
    const server = await this.serve(setup, topics)

    topics.addServer(server)
    this.server = server
    if (previous !== null) {
      void previous.stop(false)
      this.forget(previous)
    }

    this.confirm(server.hostname, server.port)
  }

  /**
   * Drops a replaced server from the topics once its clients are gone
   * @param server the replaced server
   */
  private forget(server: TopicPublisher): void {
    for (const client of this.clients.values()) {
      if (client.owner === server) return
    }

    this.topics?.removeServer(server)
  }

  /**
   * Starts a server wired to the main thread
   * @param setup address, certificates and limits
   * @param topics shared by every client on the thread
   */
  private serve(
    setup: WebSocketThreadSetup,
    topics: WebSocketTopics,
  ): Promise<RuntimeWebSocketServer<WebSocketThreadState>> {
    const limits = ThreadHost.limits(setup)

    return Runtime.current.serveWebSocket<WebSocketThreadState>({
      /**
       * Interface to bind
       */
      hostname: setup.hostname,
      /**
       * Port every thread shares
       */
      port: setup.port,
      /**
       * Lets the other threads bind it too
       */
      reusePort: true,
      ...(setup.tls === undefined ? {} : { tls: setup.tls }),
      /**
       * Holds a request for the verdict
       * @param request the request
       * @param owner server to upgrade on
       */
      fetch: (
        request: Request,
        owner: RuntimeWebSocketServer<WebSocketThreadState>,
      ): Promise<Response | undefined> => {
        const answer = this.ask(request, owner)
        this.answers.add(answer)
        return answer.finally((): void => {
          this.answers.delete(answer)
        })
      },
      /**
       * Passes a fault on
       * @param error what went wrong
       */
      onError: (error: unknown): void => {
        this.fault(error)
      },
      /**
       * Limits and callbacks
       */
      websocket: {
        /**
         * Biggest message a client may send
         */
        maxPayloadLength: setup.maxPayloadLength,
        /**
         * Seconds before an idle socket closes
         */
        idleTimeout: setup.idleTimeout,
        /**
         * Bytes the runtime may hold per socket
         */
        backpressureLimit: setup.backpressureLimit,
        /**
         * Whether slow readers are dropped
         */
        closeOnBackpressureLimit: setup.closeOnBackpressureLimit,
        /**
         * Compression
         */
        perMessageDeflate: setup.perMessageDeflate,
        /**
         * Keep-alive pings
         */
        sendPings: setup.sendPings,
        /**
         * Tells the main thread about a new client
         * @param socket its socket
         */
        open: (socket: RuntimeWebSocket<WebSocketThreadState>): void => {
          const { id } = socket.data
          const client = new WebSocketThreadClient(
            id,
            socket,
            topics,
            limits,
            this.outbox,
          )
          socket.data.client = client
          this.clients.set(id, client)
          this.outbox.signal(ThreadKind.open, id)
        },
        /**
         * Passes a message on
         * @param socket the socket
         * @param message text or bytes
         */
        message: (
          socket: RuntimeWebSocket<WebSocketThreadState>,
          message: string | Uint8Array,
        ): void => {
          const { id, client } = socket.data
          if (typeof message === 'string') {
            this.outbox.text(ThreadKind.text, id, message)
          } else {
            this.outbox.bytes(ThreadKind.binary, id, message)
          }

          if (client !== null) this.restrain(client)
        },
        ...(setup.controlFrames
          ? {
              /**
               * Passes a ping on
               * @param socket the socket
               * @param data its payload
               */
              ping: (
                socket: RuntimeWebSocket<WebSocketThreadState>,
                data: Uint8Array,
              ): void => {
                this.passControl(ThreadKind.ping, socket.data, data)
              },
              /**
               * Passes a pong on
               * @param socket the socket
               * @param data its payload
               */
              pong: (
                socket: RuntimeWebSocket<WebSocketThreadState>,
                data: Uint8Array,
              ): void => {
                this.passControl(ThreadKind.pong, socket.data, data)
              },
            }
          : {}),
        /**
         * Sends what waited
         * @param socket the socket
         */
        drain: (socket: RuntimeWebSocket<WebSocketThreadState>): void => {
          socket.data.client?.outbound.drain()
        },
        /**
         * Tells the main thread it closed
         * @param socket the socket
         * @param code RFC 6455 status
         * @param reason close reason
         */
        close: (
          socket: RuntimeWebSocket<WebSocketThreadState>,
          code: number,
          reason: string,
        ): void => {
          this.ended(socket.data, code, reason)
        },
      },
    })
  }

  /**
   * Passes a ping or pong on
   * @param kind which one
   * @param state what the socket carries
   * @param data its payload
   */
  private passControl(
    kind: number,
    state: WebSocketThreadState,
    data: Uint8Array,
  ): void {
    this.outbox.bytes(kind, state.id, data)
    if (state.client !== null) this.restrain(state.client)
  }

  /**
   * Has the main thread decide on a request
   * @param request the request
   * @param server server to upgrade on
   */
  private async ask(
    request: Request,
    server: RuntimeWebSocketServer<WebSocketThreadState>,
  ): Promise<Response | undefined> {
    if (this.outbox.isFull) return new Response(null, { status: 503 })

    const id = this.claim(this.clients)
    const upgrade: WebSocketThreadUpgrade = {
      /**
       * URL the client asked for
       */
      url: request.url,
      /**
       * HTTP method it used
       */
      method: request.method,
      /**
       * Request headers in order
       */
      headers: [...request.headers],
      /**
       * Peer IP
       */
      address: server.requestIP(request)?.address ?? '',
    }
    const { promise, resolve } = Promise.withResolvers<Verdict>()
    this.requests.set(id, resolve)
    this.outbox.text(ThreadKind.request, id, JSON.stringify(upgrade))

    const verdict = await promise
    if ('status' in verdict) {
      return new Response(null, { status: verdict.status })
    }

    let status = 400
    try {
      const upgraded = server.upgrade(request, {
        /**
         * Filled in once the socket opens
         */
        data: { id, owner: server, client: null },
        ...(verdict.headers.length === 0 ? {} : { headers: verdict.headers }),
      })
      if (upgraded) return undefined
    } catch (error) {
      status = 500
      this.fault(error)
    }

    this.outbox.closing(id, 1006, '')
    return new Response(null, { status })
  }

  /**
   * Waits for the last answers to go out, then says so
   */
  private async finish(): Promise<void> {
    await Promise.allSettled(this.answers)
    await Promise.race([
      this.server?.emptied,
      new Promise<void>((resolve: () => void): void => {
        setTimeout(resolve, WebSocketThreadHost.grace)
      }),
    ])
    this.outbox.signal(ThreadKind.leave, 0)
  }

  /**
   * Handles one record
   * @param kind what it means
   * @param id socket or request it's about
   * @param size bytes that follow
   * @param batch positioned at those bytes
   */
  protected receive(
    kind: number,
    id: number,
    size: number,
    batch: ByteBuf,
  ): void {
    switch (kind) {
      case ThreadKind.publishText:
      case ThreadKind.publishBinary:
        this.publish(kind, id, size, batch)
        return
      case ThreadKind.accept:
        this.settle(id, {
          /**
           * Extra headers for the 101
           */
          headers:
            size === 0
              ? []
              : (JSON.parse(batch.readString(size)) as [string, string][]),
        })
        return
      case ThreadKind.reject:
        this.settle(id, { status: batch.readUint32() })
        return
      case ThreadKind.stop:
        void this.server?.stop(false)
        this.outbox.signal(ThreadKind.stop, 0)
        return
      case ThreadKind.leave:
        void this.finish()
        return
    }

    const client = this.clients.get(id)
    if (client !== undefined) this.apply(client, kind, size, batch)
  }

  /**
   * Does what a record says to one client
   * @param client the client
   * @param kind what to do
   * @param size bytes that follow
   * @param batch positioned at those bytes
   */
  private apply(
    client: WebSocketThreadClient,
    kind: number,
    size: number,
    batch: ByteBuf,
  ): void {
    const { outbound } = client
    switch (kind) {
      case ThreadKind.text:
        this.lend(client)
        outbound.post(batch.readString(size), size)
        return
      case ThreadKind.binary:
        this.post(client, batch, size)
        return
      case ThreadKind.subscribe:
        outbound.subscribe(batch.readString(size))
        return
      case ThreadKind.unsubscribe:
        outbound.unsubscribe(batch.readString(size))
        return
      case ThreadKind.check:
        this.check(client.id, outbound)
        return
      case ThreadKind.pause:
        client.pause()
        return
      case ThreadKind.resume:
        client.resume()
        return
      case ThreadKind.terminate:
        client.socket.terminate()
        return
      case ThreadKind.ping:
        outbound.write(
          new PingWebSocketFrame(
            ByteBuf.wrap(WebSocketThreadHost.view(batch, size)),
          ),
        )
        break
      case ThreadKind.pong:
        outbound.write(
          new PongWebSocketFrame(
            ByteBuf.wrap(WebSocketThreadHost.view(batch, size)),
          ),
        )
        break
      case ThreadKind.close:
        outbound.write(
          new CloseWebSocketFrame(
            batch.readUint16(),
            batch.readString(size - 2),
          ),
        )
    }

    outbound.flush()
  }

  /**
   * Sends a binary message, small ones are borrowed from the running batch
   * @param client who gets it
   * @param batch positioned at the message
   * @param size how long it is
   */
  private post(
    client: WebSocketThreadClient,
    batch: ByteBuf,
    size: number,
  ): void {
    if (size > ThreadInbox.chunkLimit) {
      client.outbound.post(WebSocketThreadHost.view(batch, size), size)
      return
    }

    this.lend(client)
    client.outbound.postRange(
      batch.array,
      batch.arrayOffset + batch.readerIndex,
      size,
    )
  }

  /**
   * Publishes to its clients on a topic
   * @param kind text or bytes
   * @param except client that doesn't get it, or 0
   * @param size bytes that follow
   * @param batch positioned at those bytes
   */
  private publish(
    kind: number,
    except: number,
    size: number,
    batch: ByteBuf,
  ): void {
    const { server, topics } = this
    if (server === null || topics === null) return

    const length = batch.readUint32()
    const topic = batch.readString(length)
    const rest = size - 4 - length
    const content =
      kind === ThreadKind.publishText
        ? batch.readString(rest)
        : WebSocketThreadHost.view(batch, rest)
    const publisher = this.clients.get(except)

    topics.publish(
      publisher?.socket ?? server,
      topic,
      content,
      publisher?.outbound ?? null,
      publisher?.owner ?? server,
    )
  }

  /**
   * Passes on what the main thread decided
   * @param id the request
   * @param verdict what it decided
   */
  private settle(id: number, verdict: Verdict): void {
    this.requests.get(id)?.(verdict)
    this.requests.delete(id)
  }

  /**
   * Forgets a closed socket and tells the main thread
   * @param state what the socket carried
   * @param code RFC 6455 status
   * @param reason close reason
   */
  private ended(
    state: WebSocketThreadState,
    code: number,
    reason: string,
  ): void {
    const { id, client } = state
    if (client !== null) {
      client.outbound.fail(new Error('Channel is closed'))
      this.drop(client)
      this.clients.delete(id)
      if (client.owner !== this.server) this.forget(client.owner)
    }

    this.outbox.closing(id, code, reason)
  }
}
