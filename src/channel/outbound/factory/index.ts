import type { Transport } from '../../transport/contract/index.ts'
import type { Outbound } from '../contract/index.ts'
import type { OutboundEvents } from '../events/index.ts'
import type { OutboundLimits } from '../limits/index.ts'

/**
 * Builds the outbound side for a channel's transport
 */
export type OutboundFactory = (
  transport: Transport,
  limits: OutboundLimits,
  events: OutboundEvents,
) => Outbound
