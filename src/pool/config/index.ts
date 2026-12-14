import type { Bootstrap, ConnectOptions } from '../../bootstrap/client/index.ts'
import type { Channel } from '../../channel/index.ts'
import type { ChannelPoolOptions } from '../options/index.ts'

/**
 * Validated and defaulted settings for a channel pool
 * @class
 */
export class PoolConfig {
  /**
   * Default maximum queued waiters
   */
  public static readonly defaultMaxWaiters: number = 1024

  /**
   * Default acquire timeout in milliseconds
   */
  public static readonly defaultAcquireTimeout: number = 5000

  /**
   * Default idle timeout in milliseconds
   */
  public static readonly defaultIdleTimeout: number = 60000

  /**
   * Default drain wait timeout in milliseconds
   */
  public static readonly defaultDrainTimeout: number = 5000

  /**
   * Client bootstrap opening outbound connections
   */
  public readonly bootstrap: Bootstrap

  /**
   * Destination address passed to bootstrap.connect
   */
  public readonly address: ConnectOptions

  /**
   * Minimum connections to retain
   */
  public readonly min: number

  /**
   * Maximum concurrent connections allowed
   */
  public readonly max: number

  /**
   * Maximum queued waiters, or 0 for unlimited
   */
  public readonly maxWaiters: number

  /**
   * Default acquire timeout in milliseconds, or 0 for none
   */
  public readonly acquireTimeout: number

  /**
   * Idle expiry in milliseconds, or 0 for none
   */
  public readonly idleTimeout: number

  /**
   * Optional custom health predicate
   */
  public readonly healthCheck: ((channel: Channel) => boolean) | undefined

  /**
   * Builds a validated pool configuration
   * @param bootstrap client bootstrap opening connections
   * @param address target TCP or Unix address
   * @param min minimum connections to retain
   * @param max maximum concurrent connections allowed
   * @param maxWaiters maximum queued waiters, or 0 for unlimited
   * @param acquireTimeout default acquire timeout in milliseconds, or 0
   * @param idleTimeout idle expiry in milliseconds, or 0
   * @param healthCheck optional custom health predicate
   */
  private constructor(
    bootstrap: Bootstrap,
    address: ConnectOptions,
    min: number,
    max: number,
    maxWaiters: number,
    acquireTimeout: number,
    idleTimeout: number,
    healthCheck: ((channel: Channel) => boolean) | undefined,
  ) {
    this.bootstrap = bootstrap
    this.address = address
    this.min = min
    this.max = max
    this.maxWaiters = maxWaiters
    this.acquireTimeout = acquireTimeout
    this.idleTimeout = idleTimeout
    this.healthCheck = healthCheck
  }

  /**
   * Parses caller options with pool defaults
   * @param options caller settings
   */
  public static parse(options: ChannelPoolOptions): PoolConfig {
    const reason = PoolConfig.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    return new PoolConfig(
      options.bootstrap,
      options.address,
      options.min ?? 0,
      options.max,
      options.maxWaiters ?? PoolConfig.defaultMaxWaiters,
      options.acquireTimeout ?? PoolConfig.defaultAcquireTimeout,
      options.idleTimeout ?? PoolConfig.defaultIdleTimeout,
      options.healthCheck,
    )
  }

  /**
   * Reason the options are unusable, or null
   * @param options caller settings
   */
  private static refusal(options: ChannelPoolOptions): string | null {
    if (!Number.isInteger(options.max) || options.max < 1) {
      return 'Max is invalid'
    }

    const min = options.min ?? 0
    if (!Number.isInteger(min) || min < 0 || min > options.max) {
      return 'Min is invalid'
    }

    const maxWaiters = options.maxWaiters ?? PoolConfig.defaultMaxWaiters
    if (!Number.isInteger(maxWaiters) || maxWaiters < 0) {
      return 'Max waiters is invalid'
    }

    const acquireTimeout =
      options.acquireTimeout ?? PoolConfig.defaultAcquireTimeout
    if (!Number.isFinite(acquireTimeout) || acquireTimeout < 0) {
      return 'Acquire timeout is invalid'
    }

    const idleTimeout = options.idleTimeout ?? PoolConfig.defaultIdleTimeout
    if (!Number.isFinite(idleTimeout) || idleTimeout < 0) {
      return 'Idle timeout is invalid'
    }

    return null
  }
}
