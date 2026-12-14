import type { Channel } from '../../../connection/index.ts'
import type { SlowConsumerPolicy } from '../policy/index.ts'

/**
 * Settings for handling channels whose outbound queue is full
 */
export type SlowConsumerOptions = {
  /**
   * Strategy for an unwritable channel
   */
  readonly policy: SlowConsumerPolicy

  /**
   * Consecutive drops before closing, zero for no limit
   */
  readonly maxDrops?: number

  /**
   * Hook called after a drop or slow close
   */
  readonly onSlow?: (
    channel: Channel,
    action: 'drop' | 'close',
    drops: number,
  ) => void
}
