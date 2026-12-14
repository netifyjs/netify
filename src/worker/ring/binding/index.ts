/**
 * Validated backing memory and header view for a shared ring
 */
export type RingBinding = {
  /**
   * Backing shared memory passed across threads
   */
  readonly buffer: SharedArrayBuffer

  /**
   * Data region size in bytes
   */
  readonly capacity: number

  /**
   * Atomic header words
   */
  readonly header: Int32Array
}
