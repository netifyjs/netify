/**
 * A raw entry from a list of shards
 */
export type ListedShard = {
  /**
   * Its id
   */
  readonly id: unknown

  /**
   * Where it listens
   */
  readonly address: unknown
}
