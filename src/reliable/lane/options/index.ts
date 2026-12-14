import type { Delivery } from '../delivery/index.ts'

/**
 * Settings for one lane
 */
export type LaneOptions = {
  /**
   * Delivery guarantee for everything sent on this lane
   */
  readonly delivery: Delivery

  /**
   * Queue cap override in bytes for this lane
   */
  readonly maxQueuedBytes?: number

  /**
   * Resend cap override for this lane
   */
  readonly maxResends?: number

  /**
   * Outgoing packing priority, higher values pack first, 0 by default
   */
  readonly priority?: number
}
