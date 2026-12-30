import type { ProbedThread } from '../../../inspection/thread/index.ts'
import { isIP } from 'node:net'
import { networkInterfaces } from 'node:os'

import { Runtime } from '../../../runtime/index.ts'
import type {
  RuntimeThread,
  RuntimeUdpBufferKind,
  RuntimeUdpBufferResize,
  RuntimeUdpHandler,
  RuntimeUdpRemoteAddress,
  RuntimeUdpSocket,
} from '../../../runtime/types/index.ts'
import type { ThreadLinkEvents } from '../../../threads/link/index.ts'
import { ThreadPool } from '../../../threads/pool/index.ts'
import { UdpThreadLink } from '../link/index.ts'
import type { UdpThreadSetup } from '../setup/index.ts'

/**
 * Where to listen and on how many threads
 */
export type UdpThreadOptions = {
  /**
   * Threads holding the sockets
   */
  readonly threads: number

  /**
   * Interface to bind
   */
  readonly hostname: string

  /**
   * Port to bind, 0 for any
   */
  readonly port: number

  /**
   * Bytes of datagrams the kernel holds per socket, or null
   */
  readonly receiveBufferSize: number | null

  /**
   * Same for the way out
   */
  readonly sendBufferSize: number | null

  /**
   * Bytes that may wait to be sent
   */
  readonly maxPendingBytes: number

  /**
   * Callbacks for the socket
   */
  readonly socket: RuntimeUdpHandler

  /**
   * Hears about anything that went wrong on a thread
   */
  readonly failed: (error: unknown) => void
}

/**
 * UDP port held by other threads
 * @class
 */
export class UdpThreadSocket implements RuntimeUdpSocket {
  /**
   * Most addresses whose way in is remembered
   */
  private static readonly routeLimit: number = 65_536

  /**
   * Bound interface
   */
  public readonly hostname: string

  /**
   * Bound port
   */
  public readonly port: number

  /**
   * Always null, it isn't connected to anybody
   */
  public readonly remoteAddress: RuntimeUdpRemoteAddress | null

  /**
   * Callbacks for the socket
   */
  private readonly handler: RuntimeUdpHandler

  /**
   * Socket for everything the threads don't get, or null
   */
  private wide: RuntimeUdpSocket | null

  /**
   * Buffer sizes the kernel granted
   */
  private readonly granted: ReadonlyMap<RuntimeUdpBufferKind, number>

  /**
   * The threads, or null
   */
  private readonly pool: ThreadPool<UdpThreadSetup, UdpThreadLink> | null

  /**
   * Local address each peer came in through, or null with only one
   */
  private readonly routes: Map<string, number> | null

  /**
   * Datagrams the threads lost
   */
  private missing: number

  /**
   * Settles once every socket is gone, or null
   */
  private leaving: Promise<void> | null

  /**
   * @param options where to listen and on how many threads
   * @param port port that's free
   * @param granted buffer sizes the kernel granted
   */
  private constructor(
    options: UdpThreadOptions,
    port: number,
    granted: ReadonlyMap<RuntimeUdpBufferKind, number>,
  ) {
    const addresses = UdpThreadSocket.addresses(options.hostname)

    this.hostname = options.hostname
    this.port = port
    this.remoteAddress = null
    this.handler = options.socket
    this.wide = null
    this.granted = granted
    this.routes = UdpThreadSocket.isSpecific(options.hostname, addresses)
      ? null
      : new Map<string, number>()
    this.missing = 0
    this.leaving = null
    this.pool =
      addresses.length === 0
        ? null
        : new ThreadPool<UdpThreadSetup, UdpThreadLink>({
            /**
             * How many
             */
            threads: options.threads,
            /**
             * What each one starts with
             */
            setup: {
              /**
               * Interface that was asked for
               */
              hostname: options.hostname,
              /**
               * Port they all share
               */
              port,
              addresses,
              /**
               * Kernel buffer on the way in
               */
              receiveBufferSize: options.receiveBufferSize,
              /**
               * Kernel buffer on the way out
               */
              sendBufferSize: options.sendBufferSize,
              /**
               * Off by default
               */
              broadcast: false,
              /**
               * System default
               */
              ttl: null,
              /**
               * Bytes that may wait to be sent
               */
              maxPendingBytes: options.maxPendingBytes,
            },
            /**
             * Wires a new thread up
             * @param thread the thread
             * @param events who its link reports to
             */
            connect: (
              thread: RuntimeThread,
              events: ThreadLinkEvents,
            ): UdpThreadLink => this.connect(thread, events),
            /**
             * Passes a fault on
             */
            failed: options.failed,
          })
  }

  /**
   * Binds the port and starts the threads
   * @param options where to listen and on how many threads
   */
  public static async open(
    options: UdpThreadOptions,
  ): Promise<UdpThreadSocket> {
    const claimed = await UdpThreadSocket.claim(options)
    const socket = new UdpThreadSocket(options, claimed.port, claimed.granted)

    if (socket.routes !== null) await socket.widen(options)
    try {
      await socket.pool?.start()
    } catch (error) {
      socket.wide?.close()
      throw error
    }

    return socket
  }

  /**
   * Whether it's closed
   */
  public get closed(): boolean {
    return this.leaving !== null
  }

  /**
   * Settles once every socket is gone, or null
   */
  public get released(): Promise<void> | null {
    return this.leaving
  }

  /**
   * Datagrams the threads lost
   */
  public get lost(): number {
    return this.missing
  }

  /**
   * Sends one datagram, false if there's no room
   * @param bytes the packet
   * @param port recipient port
   * @param hostname recipient address
   */
  public send(bytes: Uint8Array, port?: number, hostname?: string): boolean {
    if (port === undefined || hostname === undefined) {
      throw new Error('Recipient is missing')
    }

    const local = this.routeTo(hostname)
    const link = local === null ? null : this.linkFor(port)
    if (local === null || link === null) {
      return this.wide?.send(bytes, port, hostname) ?? this.miss()
    }
    if (link.outbox.isFull) return false

    link.send(bytes, local, port, hostname)
    return true
  }

  /**
   * Sends several datagrams and says how many were taken
   * @param packets bytes, port and address of each one
   */
  public sendMany(packets: readonly (Uint8Array | number | string)[]): number {
    let sent = 0
    while (sent * 3 < packets.length) {
      const bytes = packets[sent * 3]
      if (!(bytes instanceof Uint8Array)) throw new Error('Packet is missing')

      const taken =
        packets[sent * 3 + 3] === bytes
          ? this.spread(packets, bytes, sent)
          : this.sendAt(packets, bytes, sent)
      if (taken === 0) break

      sent += taken
    }

    return sent
  }

  /**
   * How each thread is doing
   */
  public threads(): readonly ProbedThread[] {
    return this.pool?.read(false) ?? []
  }

  /**
   * Closes every socket once everything is out
   */
  public close(): void {
    if (this.leaving !== null) return

    const { wide } = this
    wide?.close()
    this.leaving = Promise.all([wide?.released, this.pool?.stop(false)]).then(
      (): void => undefined,
    )
  }

  /**
   * Allows or refuses sending broadcasts
   * @param enabled which one
   */
  public setBroadcast(enabled: boolean): void {
    this.wide?.setBroadcast(enabled)
    this.pool?.revise({ broadcast: enabled })
  }

  /**
   * Sets how many hops a packet survives
   * @param ttl the hops
   */
  public setTTL(ttl: number): void {
    this.wide?.setTTL(ttl)
    this.pool?.revise({ ttl })
  }

  /**
   * Joins a multicast group, false if this address can't
   * @param group the group
   * @param interfaceAddress interface to join on
   */
  public addMembership(group: string, interfaceAddress?: string): boolean {
    return this.wide?.addMembership(group, interfaceAddress) ?? false
  }

  /**
   * Leaves a multicast group
   * @param group the group
   * @param interfaceAddress interface it was joined on
   */
  public dropMembership(group: string, interfaceAddress?: string): boolean {
    return this.wide?.dropMembership(group, interfaceAddress) ?? false
  }

  /**
   * Buffer size the kernel granted at the start, or null
   * @param kind which way
   */
  public resizeBuffer(
    kind: RuntimeUdpBufferKind,
  ): RuntimeUdpBufferResize | null {
    const applied = this.granted.get(kind)
    return applied === undefined ? null : { applied }
  }

  /**
   * Finds a free port and tries the buffer sizes on it
   * @param options where to listen
   */
  private static async claim(options: UdpThreadOptions): Promise<{
    readonly port: number
    readonly granted: ReadonlyMap<RuntimeUdpBufferKind, number>
  }> {
    const socket = await Runtime.current.udpSocket({
      /**
       * Same interface the threads will use
       */
      hostname: options.hostname,
      /**
       * Same port as well
       */
      port: options.port,
      /**
       * Early datagrams are dropped
       */
      socket: {},
    })
    const { port } = socket
    const granted = new Map<RuntimeUdpBufferKind, number>()
    const sizes = {
      receive: options.receiveBufferSize,
      send: options.sendBufferSize,
    }

    try {
      for (const kind of ['receive', 'send'] as const) {
        const size = sizes[kind]
        const applied = size === null ? null : socket.resizeBuffer(kind, size)
        if (applied !== null) granted.set(kind, applied.applied)
      }
    } finally {
      socket.close()
      await socket.released
    }

    return { port, granted }
  }

  /**
   * Local addresses that get a socket on every thread
   * @param hostname interface that was asked for
   */
  private static addresses(hostname: string): string[] {
    const family = isIP(hostname)
    const locals = Object.values(networkInterfaces())
      .flatMap((entries) => entries ?? [])
      .filter(
        (entry): boolean => entry.family === (family === 6 ? 'IPv6' : 'IPv4'),
      )
      .map((entry): string =>
        entry.scopeid === undefined || entry.scopeid === 0
          ? entry.address
          : `${entry.address}%${String(entry.scopeid)}`,
      )
    if (hostname === '0.0.0.0' || hostname === '::') return locals

    const isLocal =
      family === 0 || hostname.startsWith('127.') || locals.includes(hostname)
    return isLocal ? [hostname] : []
  }

  /**
   * Whether every datagram comes in through one address
   * @param hostname interface that was asked for
   * @param addresses local addresses the threads bind
   */
  private static isSpecific(
    hostname: string,
    addresses: readonly string[],
  ): boolean {
    return addresses.length === 1 && addresses[0] === hostname
  }

  /**
   * Binds the socket for what the threads don't get
   * @param options where to listen
   */
  private async widen(options: UdpThreadOptions): Promise<void> {
    this.wide = await Runtime.current.udpSocket({
      /**
       * Interface that was asked for
       */
      hostname: options.hostname,
      /**
       * Port the threads bind as well
       */
      port: this.port,
      /**
       * Lets the threads in
       */
      reusePort: true,
      /**
       * Looks like one socket from outside
       */
      socket: {
        /**
         * Passes a datagram on
         * @param _ the real socket
         * @param bytes the datagram
         * @param port sender port
         * @param hostname sender address
         */
        data: (
          _: RuntimeUdpSocket,
          bytes: Uint8Array,
          port: number,
          hostname: string,
        ): void => {
          this.handler.data?.(this, bytes, port, hostname)
        },
        /**
         * Passes room on
         */
        drain: (): void => {
          this.handler.drain?.(this)
        },
        /**
         * Passes an error on
         * @param _ the real socket
         * @param error what went wrong
         */
        error: (_: RuntimeUdpSocket, error: Error): void => {
          this.handler.error?.(this, error)
        },
      },
    })
  }

  /**
   * Wires a new thread up
   * @param thread the thread
   * @param events who its link reports to
   */
  private connect(
    thread: RuntimeThread,
    events: ThreadLinkEvents,
  ): UdpThreadLink {
    return new UdpThreadLink(thread, events, {
      /**
       * Hands a datagram to the channel
       * @param bytes the datagram
       * @param local address it came in through
       * @param port sender port
       * @param hostname sender address
       */
      received: (
        bytes: Uint8Array,
        local: number,
        port: number,
        hostname: string,
      ): void => {
        this.learn(hostname, local)
        this.handler.data?.(this, bytes, port, hostname)
      },
      /**
       * Counts lost datagrams
       * @param count how many
       */
      lost: (count: number): void => {
        this.missing += count
      },
      /**
       * Passes an error on
       * @param error what went wrong
       */
      broken: (error: Error): void => {
        this.handler.error?.(this, error)
      },
      /**
       * Lets the channel send again
       */
      drained: (): void => {
        if (!this.closed) this.handler.drain?.(this)
      },
    })
  }

  /**
   * Remembers which local address a peer talks to
   * @param hostname peer address
   * @param local index of the local address
   */
  private learn(hostname: string, local: number): void {
    const { routes } = this
    if (routes === null || routes.get(hostname) === local) return

    if (routes.size >= UdpThreadSocket.routeLimit) {
      const [oldest = ''] = routes.keys()
      routes.delete(oldest)
    }

    routes.set(hostname, local)
  }

  /**
   * Local address a peer talks to, or null
   * @param hostname peer address
   */
  private routeTo(hostname: string): number | null {
    return this.routes === null ? 0 : (this.routes.get(hostname) ?? null)
  }

  /**
   * Thread that sends to a port, the same one every time
   * @param port recipient port
   */
  private linkFor(port: number): UdpThreadLink | null {
    const links = this.pool?.links ?? []
    const link = links[port % links.length] ?? null
    if (link?.isGone === false) return link

    return (
      links.find(
        (other: UdpThreadLink | null): boolean => other?.isGone === false,
      ) ?? null
    )
  }

  /**
   * Counts a datagram nobody could send
   */
  private miss(): boolean {
    this.missing += 1
    return true
  }

  /**
   * Sends one datagram of a list, 1 if it was taken
   * @param packets bytes, port and address of each one
   * @param bytes the packet
   * @param index which one
   */
  private sendAt(
    packets: readonly (Uint8Array | number | string)[],
    bytes: Uint8Array,
    index: number,
  ): number {
    const port = packets[index * 3 + 1]
    const hostname = packets[index * 3 + 2]
    if (typeof port !== 'number' || typeof hostname !== 'string') {
      throw new Error('Recipient is missing')
    }

    return this.send(bytes, port, hostname) ? 1 : 0
  }

  /**
   * Sends one packet to everyone in a row and says how many were taken
   * @param packets bytes, port and address of each one
   * @param bytes the packet
   * @param first where the row starts
   */
  private spread(
    packets: readonly (Uint8Array | number | string)[],
    bytes: Uint8Array,
    first: number,
  ): number {
    let index = first
    for (; packets[index * 3] === bytes; index++) {
      const port = packets[index * 3 + 1]
      const hostname = packets[index * 3 + 2]
      if (typeof port !== 'number' || typeof hostname !== 'string') {
        throw new Error('Recipient is missing')
      }

      const local = this.routeTo(hostname)
      const link = local === null ? null : this.linkFor(port)
      if (link?.outbox.isFull === true) break
      if (local !== null && link !== null) link.include(local, port, hostname)
      else if (this.sendAt(packets, bytes, index) === 0) break
    }

    for (const link of this.pool?.links ?? []) link?.spread(bytes)
    return index - first
  }
}
