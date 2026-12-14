import type { HandlerContext } from '../../../channel/context/index.ts'
import type { RuntimeTimeout } from '../../../runtime/types/index.ts'
import type { ShapedOutbound } from '../outbound/shaped/index.ts'

/**
 * One channel's traffic shaping state
 */
export type TrafficLane = {
  /**
   * The handler's slot in the channel
   */
  readonly context: HandlerContext

  /**
   * Bytes read as of the last message
   */
  seen: number

  /**
   * Timer that resumes reads, or null
   */
  resume: RuntimeTimeout | null

  /**
   * Outbound side holding writes to the rate, or null
   */
  outbound: ShapedOutbound | null
}
