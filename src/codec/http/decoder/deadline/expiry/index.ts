import type { HandlerContext } from '../../../../../channel/context/index.ts'

/**
 * Called once a head runs out of time
 */
export type HeadExpiry = (context: HandlerContext) => void
