import type { ControlMessage } from '../control/message/index.ts'

/**
 * One message waiting, bytes go as binary and strings as text
 */
export type QueuedMessage = Uint8Array | string | ControlMessage
