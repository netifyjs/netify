import type { Channel } from '../../channel/connection/index.ts'
import type { Outbound } from '../../channel/outbound/contract/index.ts'
import type { Pipeline } from '../../channel/pipeline/chain/index.ts'
import { ProxyProtocolHandler } from '../../codec/proxy/handler/index.ts'
import type { ProxyAddress } from '../../codec/proxy/address/index.ts'
import {
  ConnectionProbe,
  type ByteTotals,
  type ConnectionTransport,
  type ProbedConnection,
} from '../connection/index.ts'
import type { ByteJournal } from '../journal/index.ts'
import { ListenerProbe } from '../listener/index.ts'
import { InboundTap } from '../tap/inbound/index.ts'
import { OutboundTap } from '../tap/outbound/index.ts'

/**
 * A channel up close
 * @class
 */
export class ChannelProbe extends ConnectionProbe<Channel> {
  /**
   * What sees its writes, or null
   */
  private outbound: OutboundTap | null

  /**
   * @param channel the channel
   * @param transport how it gets here
   * @param namer what to call it, or null
   * @param isNew whether it connected since the last look
   */
  public constructor(
    channel: Channel,
    transport: ConnectionTransport,
    namer: ((channel: Channel) => string | null) | null,
    isNew: boolean,
  ) {
    super(
      channel,
      transport,
      namer,
      isNew ? { received: 0, sent: 0 } : ChannelProbe.count(channel),
    )

    this.outbound = null
  }

  /**
   * Handlers it runs through
   */
  protected override get pipeline(): Pipeline {
    return this.source.pipeline
  }

  /**
   * Bytes so far
   */
  protected override totals(): ByteTotals {
    return ChannelProbe.count(this.source)
  }

  /**
   * Where it comes from and what's holding it up
   */
  protected override state(): Pick<
    ProbedConnection,
    'address' | 'waiting' | 'rtt' | 'isPaused' | 'thread'
  > {
    const { source } = this
    const { remoteAddress, remotePort, pendingBytes, isReadPaused } = source
    const proxied = source.attributes.get<ProxyAddress>(
      ProxyProtocolHandler.address,
    )
    const isProxied = proxied !== null && proxied.sourceAddress !== ''

    return {
      address: isProxied
        ? ListenerProbe.join(proxied.sourceAddress, proxied.sourcePort)
        : ListenerProbe.join(remoteAddress, remotePort),
      waiting: pendingBytes,
      rtt: null,
      isPaused: isReadPaused,
      thread: source.thread,
    }
  }

  /**
   * Sends its bytes to a journal
   * @param journal where they're written down
   */
  protected override attach(journal: ByteJournal): void {
    const { source } = this
    source.pipeline.addFirst<InboundTap>(this.tapName, new InboundTap(journal))

    this.outbound = source.decorate<OutboundTap>(
      (inner: Outbound): OutboundTap => new OutboundTap(inner, journal),
    )
  }

  /**
   * Takes the journal out again
   */
  protected override detach(): void {
    const { source, outbound } = this
    this.outbound = null
    if (source.pipeline.get(this.tapName) !== null) {
      source.pipeline.remove(this.tapName)
    }

    if (outbound === null) return

    outbound.end()
    source.decorate<Outbound>((current: Outbound): Outbound =>
      outbound.unlink(current),
    )
  }

  /**
   * Bytes of a channel so far
   * @param channel the channel
   */
  private static count(channel: Channel): ByteTotals {
    return { received: channel.bytesRead, sent: channel.bytesWritten }
  }
}
