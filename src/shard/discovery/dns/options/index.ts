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
