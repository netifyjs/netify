import type { SlowConsumerOptions } from '../../../channel/group/slow/index.ts'
import type { Logger } from '../../../logger/index.ts'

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
   * Topics tracked per remote shard before it gets every publish, 65536 by default and 0 for unlimited
   */
  readonly maxRemoteTopicsPerShard?: number

  /**
   * Hears about shards with too many topics, the console by default
   */
  readonly logger?: Logger
}
