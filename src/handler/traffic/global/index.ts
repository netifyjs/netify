import {
  TrafficShapingHandler,
  type TrafficShapingOptions,
} from '../handler/index.ts'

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
