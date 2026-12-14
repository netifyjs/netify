import type { ByteBuf } from '../../../../../buffer/index.ts'

/**
 * Anything that can become body bytes
 */
export type ContentSource = ByteBuf | Uint8Array | string
