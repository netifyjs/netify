import type { SlowConsumerOptions } from '../slow/options/index.ts'

/**
 * Settings for a channel group
 */
export type ChannelGroupOptions = {
  /**
   * Backpressure policy for unwritable members
   */
  readonly slowConsumer?: SlowConsumerOptions
}
