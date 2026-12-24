import type { ByteBuf } from '../../../buffer/index.ts'
import type { PacketAddress } from '../../../udp/packet/index.ts'
import type { Delivery } from '../../lane/index.ts'
import type { PeerEngine } from '../engine/index.ts'
import type { PeerStats } from '../stats/index.ts'

/**
 * Snapshot of one peer
 */
export type PeerSnapshot = Readonly<PeerStats> & {
  /**
   * Messages waiting to go out
   */
  readonly queued: number

  /**
   * Reliable messages awaiting an ack
   */
  readonly inFlight: number

  /**
   * Smoothed round trip in ms
   */
  readonly rtt: number

  /**
   * Reliable messages each lane may have in flight
   */
  readonly window: number

  /**
   * Bytes pacing allows in flight
   */
  readonly flightLimit: number
}

/**
 * Hears about a message on its way out
 */
export type PeerWatcher = (content: ByteBuf | Uint8Array | string) => void

/**
 * Where a peer is in its life
 */
export type PeerState = 'connecting' | 'connected' | 'closed'

/**
 * One connection over reliable UDP
 * @class
 */
export class ReliablePeer {
  /**
   * Longest finish waits for acks in ms
   */
  public static readonly defaultFinishTimeout: number = 5000

  /**
   * Where its packets come from
   */
  public readonly address: PacketAddress

  /**
   * Random number the client picked for the handshake
   */
  public readonly salt: number

  /**
   * Session id both sides put on their packets
   */
  public readonly session: number

  /**
   * Packet and resend counters
   */
  public readonly stats: PeerStats

  /**
   * Your own data, the handler never touches it
   */
  public data: unknown

  /**
   * Does the work behind this peer
   */
  private readonly engine: PeerEngine

  /**
   * Hears about each message sent, or null
   */
  private watcher: PeerWatcher | null

  /**
   * @param engine does the work behind this peer
   */
  public constructor(engine: PeerEngine) {
    this.address = engine.address
    this.salt = engine.salt
    this.session = engine.session
    this.stats = engine.stats
    this.data = null
    this.engine = engine
    this.watcher = null
  }

  /**
   * Where it is in its life
   */
  public get state(): PeerState {
    return this.engine.state
  }

  /**
   * Time of the last packet in
   */
  public get lastReceivedAt(): number {
    return this.engine.lastReceivedAt
  }

  /**
   * Time of the last packet out
   */
  public get lastSentAt(): number {
    return this.engine.lastSentAt
  }

  /**
   * Whether a message ran out of resends
   */
  public get failed(): boolean {
    return this.engine.failed
  }

  /**
   * Whether it's hanging up
   */
  public get closing(): boolean {
    return this.engine.closing
  }

  /**
   * Smoothed round trip in milliseconds
   */
  public get rtt(): number {
    return this.engine.rtt
  }

  /**
   * How many lanes there are
   */
  public get laneCount(): number {
    return this.engine.laneCount
  }

  /**
   * Most bytes a message holds in one packet
   */
  public get payloadSize(): number {
    return this.engine.payloadSize
  }

  /**
   * How messages on a lane get delivered
   * @param lane lane number
   */
  public deliveryOf(lane: number): Delivery {
    return this.engine.deliveryOf(lane)
  }

  /**
   * Queues a message for the next flush or tick
   * @param lane lane number
   * @param content the bytes, don't change them afterwards
   */
  public send(lane: number, content: ByteBuf | Uint8Array | string): void {
    if (this.watcher !== null) this.watcher(content)
    this.engine.send(lane, content)
  }

  /**
   * Hears about each message sent from now on
   * @param watcher called with the bytes, or null to stop
   */
  public watch(watcher: PeerWatcher | null): void {
    this.watcher = watcher
  }

  /**
   * Sends what's queued once and hangs up on the next pass
   */
  public close(): void {
    this.engine.close()
  }

  /**
   * Hangs up once every reliable message is acked
   * @param timeout longest it may take in ms
   */
  public finish(timeout: number = ReliablePeer.defaultFinishTimeout): void {
    this.engine.finish(timeout)
  }

  /**
   * Current counters and send state
   */
  public snapshot(): PeerSnapshot {
    return this.engine.snapshot()
  }
}
