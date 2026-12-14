import type { InboundHandler } from '../../contracts/inbound/index.ts'
import type { LifecycleCallbacks } from '../../lifecycle/index.ts'

/**
 * Names of the inbound events
 */
export type InboundEvent = Exclude<
  keyof InboundHandler,
  keyof LifecycleCallbacks
>
