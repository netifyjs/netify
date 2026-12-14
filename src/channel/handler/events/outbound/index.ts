import type { OutboundHandler } from '../../contracts/outbound/index.ts'
import type { LifecycleCallbacks } from '../../lifecycle/index.ts'

/**
 * Names of the outbound events
 */
export type OutboundEvent = Exclude<
  keyof OutboundHandler,
  keyof LifecycleCallbacks
>
