import type { ByteBuf } from '../../../buffer/bytes/index.ts'

/**
 * Gets each message with the lane it came in on
 */
export type Arrival = (lane: number, content: ByteBuf) => void
