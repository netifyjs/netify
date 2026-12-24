import { isIPv6 } from 'node:net'

import { Channel, type ChannelOptions } from '../../../channel/index.ts'
import type { ChannelSetup } from '../../../channel/setup/index.ts'
import { ConsoleLogger } from '../../../logger/console/index.ts'
import { News } from '../../../news/index.ts'
import { Runtime } from '../../../runtime/index.ts'
import type {
  RuntimeUdpBufferKind,
  RuntimeUdpHandler,
  RuntimeUdpSocket,
} from '../../../runtime/types/index.ts'
import { ThreadPool } from '../../../threads/pool/index.ts'
import { DatagramChannel } from '../../channel/index.ts'
import { UdpThreadSocket } from '../../threads/index.ts'
import { DatagramTransport } from '../../transport/adapter/index.ts'
import type { UdpHandle } from '../../transport/handle/index.ts'
import type { DatagramBindOptions } from '../bind/index.ts'

/**
 * Bind options plus the single peer to lock the socket to
 */
export type DatagramConnectOptions = {
  /**
   * Peer host name or IP
   */
  readonly remoteHostname: string

  /**
   * Peer port
   */
  readonly remotePort: number
} & DatagramBindOptions

/**
 * Lets socket callbacks find the channel built after the socket opens
 */
type Binding = {
  /**
   * Null for the brief gap before open fills it in
   */
  channel: DatagramChannel | null
}

/**
 * Builder for UDP channels, either free to send anywhere or tied to one peer
 * @class
 */
export class DatagramBootstrap {
  /**
   * Every IPv4 interface
   */
  public static readonly defaultHostname: string = '0.0.0.0'

  /**
   * Every IPv6 interface
   */
  public static readonly defaultHostname6: string = '::'

  /**
   * Pipeline setup, or null
   */
  private initializer: ChannelSetup<DatagramChannel> | null

  /**
   * Applied to every channel this bootstrap opens
   */
  private settings: ChannelOptions

  /**
   * Starts with no handler and default options
   */
  public constructor() {
    this.initializer = null
    this.settings = {}
  }

  /**
   * Builds each channel's pipeline
   * @param setup adds the handlers
   */
  public handler(setup: ChannelSetup<DatagramChannel>): this {
    this.initializer = setup
    return this
  }

  /**
   * Replaces any options set earlier rather than merging
   * @param options channel settings like the logger and water marks
   */
  public options(options: ChannelOptions): this {
    this.settings = options
    return this
  }

  /**
   * Unconnected socket, every outgoing packet needs a recipient
   * @param options local address, defaults to any interface and port
   */
  public async bind(
    options: DatagramBindOptions = {},
  ): Promise<DatagramChannel> {
    const channel = await this.bindSilently(options)
    News.shared.listener(channel)
    return channel
  }

  /**
   * Unconnected socket that tools don't hear about
   * @param options local address, defaults to any interface and port
   */
  public async bindSilently(
    options: DatagramBindOptions = {},
  ): Promise<DatagramChannel> {
    const initializer = this.require()
    const reason = ThreadPool.refusal(options.threads)
    if (reason !== null) throw new RangeError(reason)

    const binding: Binding = { channel: null }

    let socket: RuntimeUdpSocket
    try {
      socket = await this.listen(options, DatagramBootstrap.handler(binding))
    } catch (cause) {
      throw new Error('Bind failed', { cause })
    }

    this.tune(socket, options)

    return this.open(
      { kind: 'bound', socket },
      binding,
      initializer,
      options.pooled ?? false,
    )
  }

  /**
   * Binds a socket on this thread or on others
   * @param options where to bind
   * @param socket callbacks for the socket
   */
  private listen(
    options: DatagramBindOptions,
    socket: RuntimeUdpHandler,
  ): Promise<RuntimeUdpSocket> {
    const {
      hostname = DatagramBootstrap.defaultHostname,
      port = 0,
      threads,
    } = options
    if (threads === undefined) {
      return Runtime.current.udpSocket({ hostname, port, socket })
    }

    const logger = this.settings.logger ?? new ConsoleLogger()
    return UdpThreadSocket.open({
      threads,
      hostname,
      port,
      socket,
      /**
       * Kernel buffer on the way in
       */
      receiveBufferSize: options.receiveBufferSize ?? null,
      /**
       * Kernel buffer on the way out
       */
      sendBufferSize: options.sendBufferSize ?? null,
      /**
       * Bytes that may wait to be sent
       */
      maxPendingBytes:
        this.settings.maxPendingBytes ?? Channel.defaultMaxPendingBytes,
      /**
       * Reports trouble on a thread
       * @param err what went wrong
       */
      failed: (err: unknown): void => {
        logger.warn({ err }, 'Datagram thread failed')
      },
    })
  }

  /**
   * Socket locked to one peer
   * @param options local address plus the peer to talk to
   */
  public async connect(
    options: DatagramConnectOptions,
  ): Promise<DatagramChannel> {
    const initializer = this.require()
    const binding: Binding = { channel: null }

    let socket: RuntimeUdpSocket
    try {
      socket = await Runtime.current.udpSocket({
        /**
         * Falls back to every interface of the peer's family
         */
        hostname:
          options.hostname ??
          DatagramBootstrap.localFor(options.remoteHostname),
        /**
         * Zero means any free port
         */
        port: options.port ?? 0,
        /**
         * Runtime callbacks that forward to the channel
         */
        socket: DatagramBootstrap.handler(binding),
        /**
         * Peer the socket gets locked to
         */
        connect: { hostname: options.remoteHostname, port: options.remotePort },
      })
    } catch (cause) {
      throw new Error('Connection failed', { cause })
    }

    this.tune(socket, options)

    return this.open(
      { kind: 'connected', socket },
      binding,
      initializer,
      options.pooled ?? false,
    )
  }

  /**
   * Sizes the socket's kernel buffers as the options ask
   * @param socket newly opened runtime UDP socket
   * @param options local address and buffer sizes
   */
  private tune(socket: RuntimeUdpSocket, options: DatagramBindOptions): void {
    this.resize(socket, 'receive', options.receiveBufferSize)
    this.resize(socket, 'send', options.sendBufferSize)
  }

  /**
   * Sizes one kernel buffer and warns if the system gave less
   * @param socket newly opened runtime UDP socket
   * @param kind which buffer
   * @param size bytes to ask for, or undefined
   */
  private resize(
    socket: RuntimeUdpSocket,
    kind: RuntimeUdpBufferKind,
    size: number | undefined,
  ): void {
    if (size === undefined) return

    const logger = this.settings.logger ?? new ConsoleLogger()
    try {
      const result = socket.resizeBuffer(kind, size)
      if (result === null) throw new Error('Socket has no descriptor')

      if (result.applied >= size) return
      logger.warn(
        { kind, asked: size, granted: result.applied },
        'Socket buffer is smaller than asked',
      )
    } catch (err) {
      logger.warn({ err, kind }, 'Socket buffer was not set')
    }
  }

  /**
   * Local interface that can reach a peer
   * @param remote the peer's host
   */
  public static localFor(remote: string): string {
    return isIPv6(remote)
      ? DatagramBootstrap.defaultHostname6
      : DatagramBootstrap.defaultHostname
  }

  /**
   * Forwards runtime socket callbacks through binding to the channel
   * @param binding filled in with the channel once it's built
   */
  private static handler(binding: Binding): RuntimeUdpHandler {
    return {
      /**
       * Hands the bytes and their sender to the channel
       */
      data: (
        _socket: RuntimeUdpSocket,
        bytes: Uint8Array,
        port: number,
        address: string,
      ): void => {
        binding.channel?.receiveDatagram(bytes, address, port)
      },
      /**
       * Socket has room again for held-back writes
       */
      drain: (): void => {
        binding.channel?.drained()
      },
      /**
       * Socket errors go to exceptionCaught, apart from refused ports
       */
      error: (_socket: RuntimeUdpSocket, error: Error): void => {
        const channel = binding.channel
        if (channel === null || DatagramTransport.isRefused(error)) return
        channel.failed(error)
      },
    }
  }

  /**
   * Throws Handler is not set if handler was never called
   */
  private require(): ChannelSetup<DatagramChannel> {
    if (this.initializer === null) throw new Error('Handler is not set')

    return this.initializer
  }

  /**
   * Builds the channel and runs setup, closing it again if setup throws
   * @param socket tagged runtime UDP socket
   * @param binding gets pointed at the new channel
   * @param setup adds the handlers
   * @param pooled whether received packets are reused
   */
  private open(
    socket: UdpHandle,
    binding: Binding,
    setup: ChannelSetup<DatagramChannel>,
    pooled: boolean,
  ): DatagramChannel {
    const channel = new DatagramChannel(
      new DatagramTransport(socket),
      this.settings,
      pooled,
    )
    binding.channel = channel

    channel.activate((): void => {
      setup(channel)
    })
    if (!channel.isActive) throw new Error('Channel setup failed')

    return channel
  }
}
