import type { Logger } from '../../../../logger/index.ts'
import type { RuntimeRedisClient } from '../../../../runtime/types/index.ts'

/**
 * Settings for RedisDiscovery
 */
export type RedisDiscoveryOptions = {
  /**
   * Connection the commands run on
   */
  readonly redis: RuntimeRedisClient

  /**
   * Cluster name for Redis keys
   */
  readonly cluster: string

  /**
   * Milliseconds a shard keeps its place without renewing it, 10000 by default
   */
  readonly lease?: number

  /**
   * Hears about renewals that failed, the console by default
   */
  readonly logger?: Logger
}
