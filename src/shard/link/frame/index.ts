/**
 * One frame's contents before the length goes on
 */
export type LinkFrame = {
  /**
   * Messages or relayed records
   */
  readonly kind: number

  /**
   * What the frame carries
   */
  readonly body: Uint8Array
}
