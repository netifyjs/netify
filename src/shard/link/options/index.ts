import type { Logger } from '../../../logger/index.ts'
import type { Discovery, ShardPeer } from '../../member/index.ts'

/**
 * Settings for ShardLink
 */
export type ShardLinkOptions = {
  /**
   * This shard, the cluster worker id by default
   */
  readonly id?: number

  /**
   * Every shard's address by id, Unix sockets for the local cluster by default
   */
  readonly peers?: readonly ShardPeer[]

  /**
   * Finds shards as they come and go, in place of peers
   */
  readonly discovery?: Discovery

  /**
   * Where other shards reach this one, needed with discovery
   */
  readonly address?: ShardPeer

  /**
   * Where this shard listens, the address by default
   */
  readonly bind?: ShardPeer

  /**
   * Milliseconds between discovery checks, 1000 by default
   */
  readonly refresh?: number

  /**
   * How long a request waits for its reply in milliseconds, 5000 by default
   */
  readonly timeout?: number

  /**
   * How long a handed off player waits to be claimed in milliseconds, 30000 by default
   */
  readonly handoffTimeout?: number

  /**
   * Biggest message in bytes, 16 MiB by default
   */
  readonly maxMessageSize?: number

  /**
   * Unsent bytes a shard may have waiting, 16 MiB by default
   */
  readonly maxBacklog?: number

  /**
   * Secret other shards must prove
   */
  readonly secret?: string | Uint8Array

  /**
   * Allows remote links without a secret
   */
  readonly insecure?: boolean

  /**
   * Where listener failures go, the console by default
   */
  readonly logger?: Logger
}
