/**
 * Gets each finished message
 */
export type Deliver = (
  content: Uint8Array,
  offset: number,
  length: number,
) => void
