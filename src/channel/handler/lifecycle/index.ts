import type { HandlerContext } from '../../context/slot/index.ts'

/**
 * Hooks every handler can have, inbound or outbound
 */
export type LifecycleCallbacks = {
  /**
   * Good place to set up timers or per-channel state
   * @param context the slot the handler was just given
   */
  handlerAdded?(context: HandlerContext): void

  /**
   * Clean up anything handlerAdded started
   * @param context the slot that's going away
   */
  handlerRemoved?(context: HandlerContext): void
}
