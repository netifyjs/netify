import { TrafficShapingHandler } from '../handler/index.ts'
import type { TrafficShapingOptions } from '../options/index.ts'

/**
 * Shapes one channel, each pipeline gets its own
 * @class
 */
export class ChannelTrafficShapingHandler extends TrafficShapingHandler {
  /**
   * Sets the limits for one channel
   * @param options rate and delay limits
   */
  public constructor(options: TrafficShapingOptions) {
    super(options)
  }
}
