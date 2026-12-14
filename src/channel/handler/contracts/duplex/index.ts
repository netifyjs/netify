import type { InboundHandler } from '../inbound/index.ts'
import type { OutboundHandler } from '../outbound/index.ts'

/**
 * A handler that sees both directions
 */
export type DuplexHandler = InboundHandler & OutboundHandler
