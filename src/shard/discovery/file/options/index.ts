/**
 * Settings for FileDiscovery
 */
export type FileDiscoveryOptions = {
  /**
   * JSON file holding a list of `{ id, address }`
   */
  readonly path: string

  /**
   * Milliseconds a shard keeps serving after it last saw itself, 10000 by default
   */
  readonly lease?: number
}
