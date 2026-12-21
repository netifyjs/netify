import {
  TrafficShapingHandler,
  type TrafficShapingOptions,
} from '../handler/index.ts'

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
