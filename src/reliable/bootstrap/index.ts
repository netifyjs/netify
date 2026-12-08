import type { ChannelOptions } from '../../channel/index.ts'
import type { ChannelSetup } from '../../channel/setup/index.ts'
import {
  DatagramBootstrap,
  type DatagramBindOptions,
} from '../../datagram/bootstrap/index.ts'
import type { DatagramChannel } from '../../datagram/channel/index.ts'
import type { PacketAddress } from '../../datagram/packet/index.ts'
import { ReliableHandler, type ReliableOptions } from '../handler/index.ts'
import type { ReliablePeer } from '../peer/index.ts'

/**
 * ReliableOptions without the role and server
 */
export type ReliableSettings = Omit<ReliableOptions, 'role' | 'server'>

/**
 * A bound reliable server
 */
export type ReliableServer = {
  /**
   * The UDP channel
   */
  readonly channel: DatagramChannel

  /**
   * The reliable handler on it
   */
  readonly handler: ReliableHandler
}

/**
 * A connected reliable client
 */
export type ReliableClient = {
  /**
   * The UDP channel
   */
  readonly channel: DatagramChannel

  /**
   * The reliable handler on it
   */
  readonly handler: ReliableHandler

  /**
   * The server
   */
  readonly peer: ReliablePeer
}

/**
 * Builder for reliable UDP servers and clients
 * @class
 */
export class ReliableBootstrap {
  /**
   * Reliable settings for each channel
   */
  private settings: ReliableSettings

  /**
   * Channel settings for each channel
   */
  private channelSettings: ChannelOptions

  /**
   * Adds your handlers after the reliable one, or null
   */
  private setup: ChannelSetup<DatagramChannel> | null

  /**
   * Starts with defaults and no handlers
   */
  public constructor() {
    this.settings = {}
    this.channelSettings = {}
    this.setup = null
  }

  /**
   * Reliable settings, like lanes, limits and encryption
   * @param options replaces anything set before
   */
  public options(options: ReliableSettings): this {
    this.settings = options
    return this
  }

  /**
   * Channel settings, like the logger
   * @param options replaces anything set before
   */
  public channelOptions(options: ChannelOptions): this {
    this.channelSettings = options
    return this
  }

  /**
   * Adds your handlers after the reliable one
   * @param setup gets each new channel
   */
  public handler(setup: ChannelSetup<DatagramChannel>): this {
    this.setup = setup
    return this
  }

  /**
   * Starts a server
   * @param address where to listen
   */
  public async bind(address: DatagramBindOptions): Promise<ReliableServer> {
    const handler = new ReliableHandler({ ...this.settings, role: 'server' })
    const channel = await this.datagram(handler).bind({
      pooled: true,
      ...address,
    })

    return { channel, handler }
  }

  /**
   * Connects and finishes the handshake
   * @param server where the server is
   */
  public async connect(server: PacketAddress): Promise<ReliableClient> {
    const handler = new ReliableHandler({
      ...this.settings,
      role: 'client',
      server,
    })
    const channel = await this.datagram(handler).bind({
      port: 0,
      pooled: true,
    })

    try {
      const peer = await handler.connected
      return { channel, handler, peer }
    } catch (cause) {
      await channel.close()
      throw new Error('Connection failed', { cause })
    }
  }

  /**
   * A datagram bootstrap with the handler first
   * @param handler the reliable handler
   */
  private datagram(handler: ReliableHandler): DatagramBootstrap {
    const setup = this.setup

    return new DatagramBootstrap()
      .options(this.channelSettings)
      .handler((channel: DatagramChannel): void => {
        channel.pipeline.addLast<ReliableHandler>('reliable', handler)
        setup?.(channel)
      })
  }
}
