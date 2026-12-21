import { Bootstrap } from '../../../bootstrap/client/index.ts'
import type { Channel } from '../../../channel/index.ts'
import type { LengthFieldBasedFrameDecoder } from '../../../codec/length/index.ts'
import { LengthFieldPrepender } from '../../../codec/prepender/index.ts'
import type { Logger } from '../../../logger/index.ts'
import { LinkHandshake } from '../../handshake/index.ts'
import type { ShardPeer } from '../../member/index.ts'
import type { LinkAgreement } from '../agreement/index.ts'
import { LinkFramer } from '../framer/index.ts'
import { ShardDialler } from '../dialler/index.ts'
import { LinkGate } from '../gate/index.ts'
import type { LinkPeer } from '../peer/index.ts'
import { LinkRpc } from '../rpc/index.ts'
import type { LinkTally } from '../tally/index.ts'
import type { ShardWatcher } from '../watcher/index.ts'

/**
 * How a shard that keeps failing is held off
 */
type Retry = {
  /**
   * Failed tries in a row
   */
  readonly failures: number

  /**
   * No dialling before this time, in milliseconds
   */
  readonly until: number
}

/**
 * Manages outbound peer channels, dialling, retry backoff and microtask flushes
 * @class
 */
export class PeerTransport {
  /**
   * Messages kept for a shard that hasn't answered the dial yet
   */
  public static readonly dialLimit: number = 4096

  /**
   * Wait after the first failed dial, in milliseconds
   */
  private static readonly firstRetryDelay: number = 25

  /**
   * Longest wait between dials, in milliseconds
   */
  private static readonly maxRetryDelay: number = 500

  /**
   * Request and dial timeout in milliseconds
   */
  private readonly timeout: number

  /**
   * Biggest message in bytes
   */
  private readonly maxMessageSize: number

  /**
   * Unsent bytes a shard may have waiting
   */
  private readonly maxBacklog: number

  /**
   * Checks shard secrets, or null
   */
  private readonly handshake: LinkHandshake | null

  /**
   * Caps connections still proving themselves
   */
  private readonly gate: LinkGate

  /**
   * Running totals
   */
  private readonly tally: LinkTally

  /**
   * Wire framer and flusher
   */
  private readonly framer: LinkFramer

  /**
   * Hears about connections that break
   */
  private readonly logger: Logger

  /**
   * Resolves a shard id to its address
   */
  private readonly addressOf: (shard: number) => ShardPeer | undefined

  /**
   * Checks whether the link is closed
   */
  private readonly isClosed: () => boolean

  /**
   * Rejects pending requests waiting on a lost shard
   */
  private readonly onShardLost: (shard: number, reason: string) => void

  /**
   * Outgoing connections by shard
   */
  private readonly connections: Map<number, LinkPeer>

  /**
   * Connections with messages waiting to go out
   */
  private dirty: Set<LinkPeer>

  /**
   * Spare set swapped with dirty during flushes
   */
  private flushing: Set<LinkPeer>

  /**
   * Earliest next dial for each shard that failed lately
   */
  private readonly retries: Map<number, Retry>

  /**
   * Shards on another runtime, already logged
   */
  private readonly foreign: Set<number>

  /**
   * Told about each lost connection
   */
  private readonly watchers: Set<ShardWatcher>

  /**
   * Bound flush for the microtask
   */
  private readonly flusher: () => void

  /**
   * @param timeout dial timeout in milliseconds
   * @param maxMessageSize biggest message in bytes
   * @param maxBacklog unsent byte cap per shard
   * @param handshake signs and checks proofs, or null
   * @param gate caps untrusted connections and widens frames
   * @param tally shared counters
   * @param framer wire framer and flusher
   * @param logger hears about connections that break
   * @param addressOf resolves shard id to peer address
   * @param isClosed checks whether the link closed
   * @param onShardLost rejects pending requests for a lost shard
   */
  public constructor(
    timeout: number,
    maxMessageSize: number,
    maxBacklog: number,
    handshake: LinkHandshake | null,
    gate: LinkGate,
    tally: LinkTally,
    framer: LinkFramer,
    logger: Logger,
    addressOf: (shard: number) => ShardPeer | undefined,
    isClosed: () => boolean,
    onShardLost: (shard: number, reason: string) => void,
  ) {
    this.timeout = timeout
    this.maxMessageSize = maxMessageSize
    this.maxBacklog = maxBacklog
    this.handshake = handshake
    this.gate = gate
    this.tally = tally
    this.framer = framer
    this.logger = logger
    this.addressOf = addressOf
    this.isClosed = isClosed
    this.onShardLost = onShardLost
    this.connections = new Map<number, LinkPeer>()
    this.dirty = new Set<LinkPeer>()
    this.flushing = new Set<LinkPeer>()
    this.retries = new Map<number, Retry>()
    this.foreign = new Set<number>()
    this.watchers = new Set<ShardWatcher>()
    this.flusher = (): void => {
      const peers = this.dirty
      if (peers.size === 0) return

      this.dirty = this.flushing
      this.flushing = peers
      for (const peer of peers) this.transmit(peer)
      peers.clear()
    }
  }

  /**
   * Calls back each time a connection to another shard is lost
   * @param watcher told which shard
   */
  public watch(watcher: ShardWatcher): void {
    this.watchers.add(watcher)
  }

  /**
   * Stops calling a watcher
   * @param watcher one given to watch
   */
  public unwatch(watcher: ShardWatcher): void {
    this.watchers.delete(watcher)
  }

  /**
   * Link protocol agreed with a shard, or null
   * @param shard the id
   */
  public versionOf(shard: number): number | null {
    const peer = this.connections.get(shard)
    if (peer?.channel === undefined || peer.channel === null) return null

    return peer.version
  }

  /**
   * Clears retry backoff after hearing from a shard
   * @param shard the shard that spoke
   */
  public clearRetry(shard: number): void {
    if (this.retries.size > 0) this.retries.delete(shard)
  }

  /**
   * Whether frames to a shard get sealed
   * @param shard the shard
   */
  public sealedTo(shard: number): boolean {
    const address = this.addressOf(shard)

    return (
      this.handshake !== null && address !== undefined && 'hostname' in address
    )
  }

  /**
   * Adds handshake sized length framing to a pipeline
   * @param channel the channel
   */
  public frame(channel: Channel): void {
    channel.pipeline
      .addLast<LengthFieldBasedFrameDecoder>(
        'frames',
        LinkGate.frames(LinkGate.handshakeFrame),
      )
      .addLast<LengthFieldPrepender>(
        'length',
        new LengthFieldPrepender({ lengthFieldLength: 4 }),
      )
  }

  /**
   * Whether a shard has too much waiting to take more
   * @param peer the connection
   * @param size bytes about to be added
   */
  public isBacked(peer: LinkPeer, size: number): boolean {
    const channel = peer.channel
    if (channel !== null) return channel.pendingBytes > this.maxBacklog

    const waiting = peer.parkedMessages + peer.queue.length
    if (waiting >= PeerTransport.dialLimit) return true

    const held = peer.parkedBytes + (peer.relayed?.readableBytes ?? 0)
    return held + size > this.maxBacklog
  }

  /**
   * Flushes a connection at the end of this turn
   * @param peer the connection
   */
  public mark(peer: LinkPeer): void {
    if (peer.channel === null) return

    if (this.dirty.size === 0) queueMicrotask(this.flusher)
    this.dirty.add(peer)
  }

  /**
   * Immediately flushes all dirty peers
   */
  public flushNow(): void {
    this.flusher()
  }

  /**
   * The connection to a shard, started if there isn't one, or null
   * @param shard the shard
   */
  public connect(shard: number): LinkPeer | null {
    const existing = this.connections.get(shard)
    if (existing !== undefined) return existing

    const address = this.addressOf(shard)
    if (address === undefined) return null

    const retry = this.retries.get(shard)
    if (retry !== undefined && performance.now() < retry.until) return null

    const dialAbort = new AbortController()
    const peer: LinkPeer = {
      shard,
      channel: null,
      dialling: null,
      dialAbort,
      queue: [],
      relayed: null,
      spareRelayed: null,
      relayCapacity: LinkFramer.relayStart,
      parked: [],
      parkedBytes: 0,
      parkedMessages: 0,
      cipher: null,
      version: 0,
      timer: null,
    }
    this.connections.set(shard, peer)

    peer.timer = setTimeout((): void => {
      peer.timer = null
      if (peer.dialAbort !== null) {
        const abort = peer.dialAbort
        peer.dialAbort = null
        abort.abort(new Error('Dial timed out'))
      }

      this.lose(shard, peer)
      void peer.dialling?.close()
    }, this.timeout)
    peer.timer.unref()

    new Bootstrap()
      .handler((channel: Channel): void => {
        this.frame(channel)
      })
      .options({
        /**
         * Room well past the backlog the link sheds at
         */
        maxPendingBytes: this.maxBacklog * 2 + this.maxMessageSize,
        /**
         * Bounds the TCP connect before the handshake starts
         */
        connectTimeout: this.timeout,
      })
      .connect(address, {
        /**
         * Cancels the dial on timeout, peer loss or link close
         */
        signal: dialAbort.signal,
      })
      .then(
        (channel: Channel): void => {
          peer.dialAbort = null
          this.opened(shard, peer, channel)
        },
        (error: unknown): void => {
          peer.dialAbort = null
          this.lose(shard, peer, PeerTransport.reasonFor(error))
        },
      )
    return peer
  }

  /**
   * Drops the connection to a shard that left or moved
   * @param shard the id
   */
  public disconnect(shard: number): void {
    const peer = this.connections.get(shard)
    if (peer !== undefined) {
      const channel = peer.channel ?? peer.dialling
      this.lose(shard, peer)
      void channel?.close()
    }

    this.retries.delete(shard)
  }

  /**
   * Aborts pending dials and closes every active outgoing channel
   */
  public async close(): Promise<void> {
    this.watchers.clear()

    const peers = [...this.connections.values()]
    const channels = peers
      .map((peer: LinkPeer): Channel | null => peer.channel ?? peer.dialling)
      .filter((channel: Channel | null): channel is Channel => channel !== null)
    for (const peer of peers) {
      if (peer.timer !== null) clearTimeout(peer.timer)
      peer.timer = null
      if (peer.dialAbort !== null) {
        const abort = peer.dialAbort
        peer.dialAbort = null
        abort.abort(new Error('Link is closed'))
      }
    }

    this.connections.clear()
    await Promise.allSettled(
      channels.map((channel: Channel): Promise<void> => channel.close()),
    )
  }

  /**
   * Sets up a new outgoing connection
   * @param shard the shard
   * @param peer the connection record
   * @param channel the new channel
   */
  private opened(shard: number, peer: LinkPeer, channel: Channel): void {
    if (this.isClosed() || this.connections.get(shard) !== peer) {
      void channel.close()
      return
    }

    peer.dialling = channel
    void channel.closed.then((): void => {
      if (this.connections.get(shard) === peer) this.lose(shard, peer)
    })

    const dialler = new ShardDialler(
      this.handshake,
      this.sealedTo(shard),
      (agreement: LinkAgreement): void => {
        this.trust(shard, peer, channel, agreement)
      },
      (reason: string): void => {
        if (reason === LinkHandshake.foreign) this.disown(shard)
        this.lose(shard, peer, reason)
        void channel.close()
      },
    )
    channel.pipeline.addLast<ShardDialler>('handshake', dialler)
    channel.writeAndFlush(dialler.hello)
  }

  /**
   * Flushes the backlog to a ready connection
   * @param shard the shard it reaches
   * @param peer the connection record
   * @param channel its channel
   * @param agreement version and cipher from the handshake
   */
  private trust(
    shard: number,
    peer: LinkPeer,
    channel: Channel,
    agreement: LinkAgreement,
  ): void {
    if (!channel.isActive) return

    if (peer.timer !== null) clearTimeout(peer.timer)
    peer.timer = null
    peer.dialling = null
    this.gate.widen(channel.pipeline)
    this.retries.delete(shard)
    this.foreign.delete(shard)
    this.tally.connects += 1
    peer.cipher = agreement.cipher
    peer.version = agreement.version
    peer.channel = channel
    this.transmit(peer)
  }

  /**
   * Logs a shard that serialises another way, once
   * @param shard the shard
   */
  private disown(shard: number): void {
    if (this.foreign.has(shard)) return

    this.foreign.add(shard)
    this.logger.warn({ shard }, 'Shard runs on another runtime')
  }

  /**
   * Sends everything queued for a shard, dropping the connection if that fails
   * @param peer the shard's connection
   */
  private transmit(peer: LinkPeer): void {
    try {
      this.framer.transmit(peer)
    } catch (err) {
      const channel = peer.channel
      this.logger.warn({ err, shard: peer.shard }, 'Shard could not be sent to')
      this.lose(peer.shard, peer)
      void channel?.close()
    }
  }

  /**
   * Forgets a connection that failed and fails requests waiting on it
   * @param shard the shard
   * @param peer the failed connection
   * @param reason what waiting requests are told
   */
  private lose(shard: number, peer: LinkPeer, reason = LinkRpc.down): void {
    const current = this.connections.get(shard) === peer
    if (current) this.connections.delete(shard)
    if (peer.channel !== null) this.tally.drops += 1
    if (peer.timer !== null) clearTimeout(peer.timer)
    peer.timer = null
    if (peer.dialAbort !== null) {
      const abort = peer.dialAbort
      peer.dialAbort = null
      abort.abort(new Error(reason))
    }

    peer.queue = []
    peer.parked = []
    peer.parkedBytes = 0
    peer.parkedMessages = 0
    peer.relayed = null
    peer.spareRelayed = null
    this.dirty.delete(peer)
    this.flushing.delete(peer)

    if (!current) return
    this.onShardLost(shard, reason)
    if (this.isClosed()) return

    const failures = (this.retries.get(shard)?.failures ?? 0) + 1
    const delay = Math.min(
      PeerTransport.maxRetryDelay,
      PeerTransport.firstRetryDelay * 2 ** (failures - 1),
    )
    this.retries.set(shard, { failures, until: performance.now() + delay })
    for (const watcher of this.watchers) watcher(shard)
  }

  /**
   * What waiting requests hear about a failed dial
   * @param error what connect threw
   */
  private static reasonFor(error: unknown): string {
    const cause = error instanceof Error ? error.cause : null
    const code =
      typeof cause === 'object' && cause !== null && 'code' in cause
        ? cause.code
        : null

    return code === 'ECONNREFUSED' || code === 'ENOENT'
      ? LinkRpc.stopped
      : LinkRpc.down
  }
}
