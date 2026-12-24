import type { Channel } from '../../../channel/connection/index.ts'
import type { Pipeline } from '../../../channel/pipeline/chain/index.ts'
import {
  ConnectionProbe,
  type ByteTotals,
  type ProbedConnection,
} from '../../../inspection/connection/index.ts'
import type { ByteJournal } from '../../../inspection/journal/index.ts'
import { ListenerProbe } from '../../../inspection/listener/index.ts'
import type { ReliablePeer } from '../../peer/index.ts'
import { PeerTap } from '../tap/index.ts'

/**
 * Settings for a peer up close
 */
export type PeerProbeOptions = {
  /**
   * Channel every peer shares
   */
  readonly channel: Channel

  /**
   * Name of the reliable handler on it
   */
  readonly handler: string

  /**
   * What to call a peer, or null
   */
  readonly namer: ((peer: ReliablePeer) => string | null) | null

  /**
   * Whether it connected since the last look
   */
  readonly isNew: boolean
}

/**
 * A peer up close
 * @class
 */
export class PeerProbe extends ConnectionProbe<ReliablePeer> {
  /**
   * Channel every peer shares
   */
  private readonly channel: Channel

  /**
   * Name of the reliable handler on it
   */
  private readonly handler: string

  /**
   * @param peer the peer
   * @param options where it is and what to call it
   */
  public constructor(peer: ReliablePeer, options: PeerProbeOptions) {
    super(
      peer,
      'udp',
      options.namer,
      options.isNew ? { received: 0, sent: 0 } : PeerProbe.count(peer),
    )

    this.channel = options.channel
    this.handler = options.handler
  }

  /**
   * Handlers it runs through
   */
  protected override get pipeline(): Pipeline {
    return this.channel.pipeline
  }

  /**
   * Bytes so far
   */
  protected override totals(): ByteTotals {
    return PeerProbe.count(this.source)
  }

  /**
   * Where it comes from and what's holding it up
   */
  protected override state(): Pick<
    ProbedConnection,
    'address' | 'waiting' | 'rtt' | 'isPaused' | 'thread'
  > {
    const { hostname, port } = this.source.address
    const { queued, rtt } = this.source.snapshot()

    return {
      address: ListenerProbe.join(hostname, port),
      waiting: queued,
      rtt,
      isPaused: this.channel.isReadPaused,
      thread: null,
    }
  }

  /**
   * Sends its bytes to a journal
   * @param journal where they're written down
   */
  protected override attach(journal: ByteJournal): void {
    this.source.watch((content): void => {
      journal.add('out', content)
    })

    this.pipeline.addAfter<PeerTap>(
      this.handler,
      this.tapName,
      new PeerTap(journal, this.source),
    )
  }

  /**
   * Takes the journal out again
   */
  protected override detach(): void {
    this.source.watch(null)
    if (this.pipeline.get(this.tapName) !== null) {
      this.pipeline.remove(this.tapName)
    }
  }

  /**
   * Bytes of a peer so far
   * @param peer the peer
   */
  private static count(peer: ReliablePeer): ByteTotals {
    const { bytesReceived, bytesSent } = peer.stats
    return { received: bytesReceived, sent: bytesSent }
  }
}
