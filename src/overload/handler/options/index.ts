import type { HandlerContext } from '../../../channel/context/index.ts'
import type { EventLoopMonitor } from '../../monitor/sampler/index.ts'
import type { OverloadAction } from '../action/index.ts'

/**
 * Settings for inbound overload shedding
 */
export type OverloadHandlerOptions = {
  /**
   * Monitor supplying the current overload state
   */
  readonly monitor: EventLoopMonitor

  /**
   * Whether to drop the message or close the channel, drop by default
   */
  readonly action?: OverloadAction

  /**
   * Returns true for messages allowed through during overload
   */
  readonly exempt?: (context: HandlerContext, message: unknown) => boolean

  /**
   * Invoked for each shed message before applying the action
   */
  readonly onShed?: (context: HandlerContext, message: unknown) => void
}
