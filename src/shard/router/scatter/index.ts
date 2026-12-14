/**
 * Per-call settings for ShardRouter.scatter
 */
export type ScatterOptions = {
  /**
   * Per-shard timeout in milliseconds
   */
  readonly timeout?: number

  /**
   * Whether to invoke this shard's local handler, true by default
   */
  readonly includeSelf?: boolean
}
