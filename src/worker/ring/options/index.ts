/**
 * Settings for a shared memory ring buffer
 */
export type SharedRingOptions = {
  /**
   * Data region size in bytes, rounded up to a power of two
   */
  readonly capacity?: number
}
