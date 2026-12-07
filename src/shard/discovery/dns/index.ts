import { resolveSrv } from 'node:dns/promises'
import { hostname } from 'node:os'

import { DiscoveryAdapter, type ListedShard } from '../adapter/index.ts'

/**
 * Settings for DnsDiscovery
 */
export type DnsDiscoveryOptions = {
  /**
   * SRV record listing every shard, like a Kubernetes headless service
   */
  readonly name: string

  /**
   * Milliseconds a shard keeps serving after it last saw itself, 10000 by default
   */
  readonly lease?: number
}

/**
 * Finds shards through an SRV record, with ids from the number at the end of each host
 * @class
 */
export class DnsDiscovery extends DiscoveryAdapter {
  /**
   * The SRV record
   */
  private readonly name: string

  /**
   * @param options record and lease
   */
  public constructor(options: DnsDiscoveryOptions) {
    super(options.lease ?? 10000)

    this.name = options.name
  }

  /**
   * The number after the last dash of a host's first label, or null
   * @param host like game-3.game.default.svc
   */
  public static ordinal(host: string): number | null {
    const label = host.split('.', 1)[0] ?? ''
    const match = /-(\d+)$/.exec(label)
    if (match === null) return null

    const id = Number(match[1])
    return Number.isSafeInteger(id) ? id : null
  }

  /**
   * The ordinal of this machine's host name
   */
  protected override fallback(): number | null {
    return DnsDiscovery.ordinal(hostname())
  }

  /**
   * Looks the record up again
   */
  protected async list(): Promise<readonly ListedShard[]> {
    let records: Awaited<ReturnType<typeof resolveSrv>>
    try {
      records = await resolveSrv(this.name)
    } catch (cause) {
      throw new Error('Shard lookup failed', { cause })
    }

    return records.map(
      (record: { name: string; port: number }): ListedShard => ({
        id: DnsDiscovery.ordinal(record.name),
        address: { hostname: record.name, port: record.port },
      }),
    )
  }
}
