import type { InboundHandler } from '../inbound/index.ts'
import type { OutboundHandler } from '../outbound/index.ts'

/**
 * Anything that can sit in a pipeline
 */
export type ChannelHandler = InboundHandler | OutboundHandler
