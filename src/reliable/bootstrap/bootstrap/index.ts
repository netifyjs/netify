import type { ChannelOptions } from '../../../channel/index.ts'
import type { ChannelSetup } from '../../../channel/setup/index.ts'
import {
  DatagramBootstrap,
  type DatagramBindOptions,
} from '../../../datagram/bootstrap/index.ts'
import type { DatagramChannel } from '../../../datagram/channel/index.ts'
import type { PacketAddress } from '../../../datagram/packet/index.ts'
import { ReliableHandler } from '../../handler/index.ts'
import { ServerHost } from '../../host/index.ts'
import type { ReliableClient } from '../client/index.ts'
import type { ReliableServer } from '../server/index.ts'
import type { ReliableSettings } from '../settings/index.ts'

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
   * @param server the server's host name or IP and its port
   */
  public async connect(server: PacketAddress): Promise<ReliableClient> {
    const hostname = await ReliableBootstrap.resolve(server.hostname)
    const handler = new ReliableHandler({
      ...this.settings,
      role: 'client',
      server: { hostname, port: server.port },
    })
    const channel = await this.datagram(handler).bind({
      hostname: DatagramBootstrap.localFor(hostname),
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
   * IP the server's host points at
   * @param hostname a name or an IP
   */
  private static async resolve(hostname: string): Promise<string> {
    try {
      return await new ServerHost(hostname).resolve()
    } catch (cause) {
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
