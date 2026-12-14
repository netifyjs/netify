import type { SlowConsumerOptions } from '../../../channel/group/slow/index.ts'

/**
 * Settings for a shard gateway
 */
export type GatewayOptions = {
  /**
   * Backpressure policy for unwritable local channels
   */
  readonly slowConsumer?: SlowConsumerOptions

  /**
   * Maximum distinct local topics allowed, 0 for unlimited
   */
  readonly maxTopics?: number

  /**
   * Maximum topics one local channel may join, 0 for unlimited
   */
  readonly maxTopicsPerChannel?: number

  /**
   * Maximum topics accepted per remote shard, 65536 by default and 0 for unlimited
   */
  readonly maxRemoteTopicsPerShard?: number
}
