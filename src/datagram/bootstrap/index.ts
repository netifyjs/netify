import type { ChannelOptions } from '../../channel/index.ts'
import { ConsoleLogger } from '../../logger/index.ts'
import type { ChannelSetup } from '../../channel/setup/index.ts'
import { SocketBuffers, type SocketBufferKind } from '../buffers/index.ts'
import { DatagramChannel } from '../channel/index.ts'
import { DatagramTransport, type UdpHandle } from '../transport/index.ts'
import type { udp } from 'bun'
import { isIPv6 } from 'node:net'

/**
 * Local side of a UDP socket, both parts optional
 */
export type DatagramBindOptions = {
  /**
   * Interface to bind, or all of them
   */
  readonly hostname?: string

  /**
   * Leave out or use 0 to let the OS pick
   */
  readonly port?: number

  /**
   * Bytes of datagrams the kernel holds for the socket, the system's default if left out
   */
  readonly receiveBufferSize?: number

  /**
   * Bytes of datagrams the kernel holds on the way out, the system's default if left out
   */
  readonly sendBufferSize?: number

  /**
   * Reuses each received packet once channelRead returns, off by default
   */
  readonly pooled?: boolean
}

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
 * Lets Bun's callbacks find the channel built after the socket opens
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
    const initializer = this.require()
    const binding: Binding = { channel: null }

    let socket: udp.Socket<'uint8array'>
    try {
      socket = await Bun.udpSocket<'uint8array'>({
        /**
         * Falls back to every interface
         */
        hostname: options.hostname ?? DatagramBootstrap.defaultHostname,
        /**
         * Zero means any free port
         */
        port: options.port ?? 0,
        /**
         * Ask Bun for Uint8Arrays so ByteBuf can wrap them
         */
        binaryType: 'uint8array',
        /**
         * Bun callbacks that forward to the channel
         */
        socket: DatagramBootstrap.handler(binding),
      })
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
   * Socket locked to one peer, so packets don't need a recipient
   * @param options local address plus the peer to talk to
   */
  public async connect(
    options: DatagramConnectOptions,
  ): Promise<DatagramChannel> {
    const initializer = this.require()
    const binding: Binding = { channel: null }

    let socket: udp.ConnectedSocket<'uint8array'>
    try {
      socket = await Bun.udpSocket<'uint8array'>({
        /**
         * Falls back to every interface of the peer's family
         */
        hostname: DatagramBootstrap.localFor(options),
        /**
         * Zero means any free port
         */
        port: options.port ?? 0,
        /**
         * Ask Bun for Uint8Arrays so ByteBuf can wrap them
         */
        binaryType: 'uint8array',
        /**
         * Bun callbacks that forward to the channel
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
   * @param socket what Bun just opened
   * @param options local address and buffer sizes
   */
  private tune(socket: object, options: DatagramBindOptions): void {
    this.resize(socket, 'receive', options.receiveBufferSize)
    this.resize(socket, 'send', options.sendBufferSize)
  }

  /**
   * Sizes one kernel buffer and warns if the system gave less
   * @param socket what Bun just opened
   * @param kind which buffer
   * @param size bytes to ask for, or undefined
   */
  private resize(
    socket: object,
    kind: SocketBufferKind,
    size: number | undefined,
  ): void {
    if (size === undefined) return

    const logger = this.settings.logger ?? new ConsoleLogger()
    try {
      if (!('fd' in socket) || typeof socket.fd !== 'number') {
        throw new Error('Socket has no descriptor')
      }

      const granted = SocketBuffers.of(socket.fd).resize(kind, size)
      if (granted >= size) return
      logger.warn(
        { kind, asked: size, granted },
        'Socket buffer is smaller than asked',
      )
    } catch (err) {
      logger.warn({ err, kind }, 'Socket buffer was not set')
    }
  }

  /**
   * Local interface a connected socket binds
   * @param options local address plus the peer to talk to
   */
  private static localFor(options: DatagramConnectOptions): string {
    if (options.hostname !== undefined) return options.hostname

    return isIPv6(options.remoteHostname)
      ? DatagramBootstrap.defaultHostname6
      : DatagramBootstrap.defaultHostname
  }

  /**
   * Bun wants callbacks before the channel exists, so they go through binding
   * @param binding filled in with the channel once it's built
   */
  private static handler(binding: Binding): udp.SocketHandler<'uint8array'> {
    return {
      /**
       * Hands the bytes and their sender to the channel
       */
      data: (
        socket: udp.Socket<'uint8array'>,
        bytes: Uint8Array,
        port: number,
        address: string,
      ): void => {
        binding.channel?.receiveDatagram(bytes, address, port)
      },
      /**
       * Socket has room again, so held-back writes can go
       */
      drain: (): void => {
        binding.channel?.drained()
      },
      /**
       * Socket errors go to exceptionCaught, apart from refused ports
       */
      error: (...args: readonly unknown[]): void => {
        const error = args.find(
          (value: unknown): value is Error => value instanceof Error,
        )
        const channel = binding.channel
        if (channel === null || DatagramTransport.isRefused(error)) return
        channel.failed(error ?? new Error('Socket failed'))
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
   * @param socket tagged socket Bun just opened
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
