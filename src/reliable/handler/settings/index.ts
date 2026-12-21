import { isIP } from 'node:net'

import type { PacketAddress } from '../../../udp/packet/index.ts'
import { KeyExchange, PacketCipher } from '../../cipher/index.ts'
import type { LaneOptions } from '../../lane/index.ts'
import { ServerHost } from '../../host/index.ts'
import { dataHeaderSize, messageHeaderSize } from '../../packet/index.ts'
import type { EncryptionOptions } from '../encryption/index.ts'
import type { ReliableOptions } from '../handler/index.ts'
import type { ReliableRole } from '../role/index.ts'
import type { SimulateOptions } from '../simulate/index.ts'

/**
 * Encryption settings with keys filled in
 */
export type ResolvedEncryption = {
  /**
   * Local keys, ready for sessions
   */
  readonly exchange: KeyExchange

  /**
   * Expected server key, or null
   */
  readonly serverPublicKey: Uint8Array | null
}

/**
 * Validated ReliableHandler settings with defaults filled in
 * @class
 */
export class HandlerSettings {
  /**
   * Reliable ordered on lane 0, unreliable on lane 1
   */
  public static readonly defaultLanes: readonly LaneOptions[] = [
    { delivery: 'reliable-ordered' },
    { delivery: 'unreliable' },
  ]

  /**
   * Server waits for peers, client connects to one
   */
  public readonly role: ReliableRole

  /**
   * Target server address, or null
   */
  public readonly server: PacketAddress | null

  /**
   * Lane settings for both ends
   */
  public readonly lanes: readonly LaneOptions[]

  /**
   * Biggest packet sent
   */
  public readonly mtu: number

  /**
   * Silence timeout in ms
   */
  public readonly timeout: number

  /**
   * Keepalive interval in ms
   */
  public readonly keepalive: number

  /**
   * Tick cadence in ms
   */
  public readonly tick: number

  /**
   * Delayed lone ack wait in ms
   */
  public readonly ackDelay: number

  /**
   * Maximum simultaneous peers
   */
  public readonly maxPeers: number

  /**
   * Maximum peers per host or IPv6 /64
   */
  public readonly maxPeersPerAddress: number

  /**
   * Biggest assembled message in bytes
   */
  public readonly maxMessageSize: number

  /**
   * Default send queue byte limit per lane
   */
  public readonly maxQueuedBytes: number

  /**
   * Default resend cap per message
   */
  public readonly maxResends: number

  /**
   * Reliable messages allowed in flight per lane
   */
  public readonly window: number

  /**
   * Loss-based congestion control switch
   */
  public readonly congestion: boolean

  /**
   * Per-peer byte send rate cap, 0 for unlimited
   */
  public readonly maxSendRate: number

  /**
   * Delivery-rate pacing switch
   */
  public readonly pacing: boolean

  /**
   * Resolved encryption keys, or null
   */
  public readonly encryption: ResolvedEncryption | null

  /**
   * Resolved simulation profile, or null
   */
  public readonly simulate: Required<SimulateOptions> | null

  /**
   * Early admission filter, or null
   */
  public readonly admit: ((address: string) => boolean) | null

  /**
   * Per-peer inbound data packet rate cap, 0 for unlimited
   */
  public readonly maxPacketsPerSecond: number

  /**
   * Forged packets before a peer is dropped, 0 for no limit
   */
  public readonly maxAuthFailures: number

  /**
   * Outbound challenge packet rate cap, 0 for unlimited
   */
  public readonly maxChallengesPerSecond: number

  /**
   * Stores resolved settings fields
   * @param options caller options
   */
  private constructor(options: ReliableOptions) {
    const simulate = options.simulate

    this.role = options.role
    this.server = HandlerSettings.canonical(options.server)
    this.lanes = options.lanes ?? HandlerSettings.defaultLanes
    this.mtu = options.mtu ?? 1200
    this.timeout = options.timeout ?? 10_000
    this.keepalive = options.keepalive ?? 1000
    this.tick = options.tick ?? 10
    this.ackDelay = options.ackDelay ?? 1
    this.maxPeers = options.maxPeers ?? 4096
    this.maxPeersPerAddress = options.maxPeersPerAddress ?? 64
    this.maxMessageSize = options.maxMessageSize ?? 256 * 1024
    this.maxQueuedBytes = options.maxQueuedBytes ?? 4 * 1024 * 1024
    this.maxResends = options.maxResends ?? 64
    this.window = options.window ?? 1024
    this.congestion = options.congestion ?? false
    this.maxSendRate = options.maxSendRate ?? 0
    this.pacing = options.pacing ?? true
    this.encryption = HandlerSettings.resolveEncryption(options.encryption)
    this.simulate =
      simulate === undefined
        ? null
        : {
            loss: simulate.loss ?? 0,
            latency: simulate.latency ?? 0,
            jitter: simulate.jitter ?? 0,
            duplicate: simulate.duplicate ?? 0,
          }
    this.admit = options.admit ?? null
    this.maxPacketsPerSecond = options.maxPacketsPerSecond ?? 0
    this.maxAuthFailures = options.maxAuthFailures ?? 0
    this.maxChallengesPerSecond = options.maxChallengesPerSecond ?? 0
  }

  /**
   * Fills defaults and throws RangeError on invalid settings
   * @param options handler settings
   */
  public static resolve(options: ReliableOptions): HandlerSettings {
    const settings = new HandlerSettings(options)
    const reason = settings.refusal()
    if (reason !== null) throw new RangeError(reason)

    return settings
  }

  /**
   * Packet size peers build to, leaving room for the cipher
   */
  public peerMtu(): number {
    return this.encryption === null
      ? this.mtu
      : this.mtu - PacketCipher.overhead
  }

  /**
   * Server address with its IP spelt as sockets report it, or null
   * @param server the caller's address
   */
  private static canonical(
    server: PacketAddress | undefined,
  ): PacketAddress | null {
    if (server === undefined) return null

    const hostname = new ServerHost(server.hostname).address ?? server.hostname
    return { hostname, port: server.port }
  }

  /**
   * Keys for encryption, or null
   * @param encryption encryption settings
   */
  private static resolveEncryption(
    encryption: boolean | EncryptionOptions | undefined,
  ): ResolvedEncryption | null {
    if (encryption === undefined || encryption === false) return null

    const custom = encryption === true ? {} : encryption
    return {
      exchange: new KeyExchange(
        custom.keyPair ?? KeyExchange.generateKeyPair(),
      ),
      serverPublicKey: custom.serverPublicKey ?? null,
    }
  }

  /**
   * Why the settings won't work, or null
   */
  private refusal(): string | null {
    if (this.role === 'client' && this.server === null) {
      return 'Server is not set'
    }

    if (this.server !== null && isIP(this.server.hostname) === 0) {
      return 'Server address is not an IP'
    }

    if (this.mtu < 256 || this.mtu > 65_507) return 'MTU is out of range'
    if (this.lanes.length < 1 || this.lanes.length > 127) {
      return 'Lane count is out of range'
    }

    if (this.window < 1 || this.window > 16_384) {
      return 'Window is out of range'
    }

    const payload = this.peerMtu() - dataHeaderSize - messageHeaderSize
    const fragments = Math.ceil(this.maxMessageSize / payload)
    if (fragments > 255 || fragments > this.window) {
      return 'Message size needs too many fragments'
    }

    if (this.tick <= 0 || this.timeout <= 0 || this.ackDelay < 0) {
      return 'Timer is out of range'
    }

    if (this.maxSendRate < 0) return 'Send rate is negative'
    if (
      !Number.isFinite(this.maxPacketsPerSecond) ||
      this.maxPacketsPerSecond < 0
    ) {
      return 'Packet rate is invalid'
    }

    if (!Number.isInteger(this.maxAuthFailures) || this.maxAuthFailures < 0) {
      return 'Forged packet limit is invalid'
    }

    if (
      !Number.isFinite(this.maxChallengesPerSecond) ||
      this.maxChallengesPerSecond < 0
    ) {
      return 'Challenge rate is invalid'
    }

    for (const lane of this.lanes) {
      if (
        lane.maxQueuedBytes !== undefined &&
        (!Number.isFinite(lane.maxQueuedBytes) || lane.maxQueuedBytes <= 0)
      ) {
        return 'Lane queue limit is invalid'
      }

      if (
        lane.maxResends !== undefined &&
        (!Number.isInteger(lane.maxResends) || lane.maxResends <= 0)
      ) {
        return 'Lane resend limit is invalid'
      }

      if (lane.priority !== undefined && !Number.isFinite(lane.priority)) {
        return 'Lane priority is invalid'
      }
    }

    if (this.maxPeersPerAddress < 1) return 'Peers per address is too low'
    return null
  }
}
