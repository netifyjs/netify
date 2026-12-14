import type { ByteBuf } from '../../../../../buffer/index.ts'

/**
 * Anything that can become a payload
 */
export type FrameSource = ByteBuf | Uint8Array | string
