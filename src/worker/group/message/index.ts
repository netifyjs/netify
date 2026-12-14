/**
 * Message carrying shared memory into a worker thread
 */
export type SharedMessage = {
  /**
   * Tags the message
   */
  readonly kind: 'netify:shared'

  /**
   * Shared memory buffer
   */
  readonly buffer: SharedArrayBuffer
}
