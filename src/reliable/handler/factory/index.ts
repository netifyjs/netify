import type { PacketAddress } from '../../../datagram/packet/index.ts'
import { PacketCipher } from '../../cipher/index.ts'
import { dataHeaderSize, messageHeaderSize } from '../../packet/index.ts'
import { ReliablePeer } from '../../peer/index.ts'
import type { Terms } from '../../terms/index.ts'
import type { HandlerSettings } from '../settings/index.ts'

/**
 * Builds configured ReliablePeer instances and session identifiers
 * @class
 */
export class PeerFactory {
  /**
   * Resolved handler settings
   */
  private readonly settings: HandlerSettings

  /**
   * Wake callback passed to every peer
   */
  private readonly wake: (peer: ReliablePeer) => void

  /**
   * Sets up peer construction for one handler
   * @param settings resolved handler settings
   * @param wake callback invoked on queued sends
   */
  public constructor(
    settings: HandlerSettings,
    wake: (peer: ReliablePeer) => void,
  ) {
    this.settings = settings
    this.wake = wake
  }

  /**
   * A random non-zero 32 bit number
   */
  public static random(): number {
    const value = crypto.getRandomValues(new Uint32Array(1))[0] ?? 0

    return value === 0 ? 1 : value
  }

  /**
   * Builds a peer wired up to the scheduler
   * @param address where it lives
   * @param session session id, or 0
   * @param salt the client's handshake number
   * @param terms limits both ends agreed on
   * @param cipher seals and opens its packets, or null
   */
  public create(
    address: PacketAddress,
    session: number,
    salt: number,
    terms: Terms,
    cipher: PacketCipher | null,
  ): ReliablePeer {
    const settings = this.settings
    const mtu =
      settings.encryption === null
        ? terms.mtu
        : terms.mtu - PacketCipher.overhead
    const payload = mtu - dataHeaderSize - messageHeaderSize

    return new ReliablePeer(
      {
        /**
         * Remote peer address
         */
        address,
        /**
         * Negotiated session identifier
         */
        session,
        /**
         * Client handshake salt
         */
        salt,
        /**
         * Session cipher, or null
         */
        cipher,
        /**
         * Lane configuration
         */
        lanes: settings.lanes,
        /**
         * Effective peer MTU
         */
        mtu,
        /**
         * Negotiated send and receive window
         */
        window: terms.window,
        /**
         * Keepalive interval in ms
         */
        keepalive: settings.keepalive,
        /**
         * Negotiated maximum message size
         */
        maxMessageSize: Math.min(
          terms.maxMessageSize,
          payload * Math.min(255, terms.window),
        ),
        /**
         * Per-lane queued byte limit
         */
        maxQueuedBytes: settings.maxQueuedBytes,
        /**
         * Per-message resend cap
         */
        maxResends: settings.maxResends,
        /**
         * Congestion window switch
         */
        congestion: settings.congestion,
        /**
         * Per-peer byte send rate cap
         */
        maxSendRate: settings.maxSendRate,
        /**
         * Delivery-rate pacing switch
         */
        pacing: settings.pacing,
        /**
         * Inbound data packet rate cap
         */
        maxPacketsPerSecond: settings.maxPacketsPerSecond,
        /**
         * Forgery cap
         */
        maxAuthFailures: settings.maxAuthFailures,
      },
      this.wake,
    )
  }
}
