import type { Channel } from '../../../channel/index.ts'

/**
 * Kept on socket.data, or undefined before open
 */
export type SocketData = Channel | undefined
