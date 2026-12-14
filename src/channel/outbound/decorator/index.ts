import type { Outbound } from '../contract/index.ts'
import type { OutboundEvents } from '../events/index.ts'
import type { OutboundLimits } from '../limits/index.ts'

/**
 * Wraps a channel's outbound side in another one
 */
export type OutboundDecorator<T extends Outbound = Outbound> = (
  inner: Outbound,
  limits: OutboundLimits,
  events: OutboundEvents,
) => T
