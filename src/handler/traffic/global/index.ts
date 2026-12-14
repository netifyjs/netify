import { TrafficShapingHandler } from '../handler/index.ts'
import type { TrafficShapingOptions } from '../options/index.ts'

/**
 * Shapes every channel it's added to against one shared limit
 * @class
 */
export class GlobalTrafficShapingHandler extends TrafficShapingHandler {
  /**
   * Sets the limits for the whole server
   * @param options rate and delay limits
   */
  public constructor(options: TrafficShapingOptions) {
    super(options)
  }
}
