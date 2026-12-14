import type { Logger } from '../../logger/index.ts'
import type { OutboundFactory } from '../outbound/factory/index.ts'

/**
 * Knobs for one connection
 */
export type ChannelOptions = {
  /**
   * Swap in pino or similar, the console is used otherwise
   */
  readonly logger?: Logger

  /**
   * Queued bytes at which the channel stops being writable, 64 KiB by default
   */
  readonly highWaterMark?: number

  /**
   * Has to drop below this to become writable again, 32 KiB by default
   */
  readonly lowWaterMark?: number

  /**
   * Queued outbound bytes that get a slow reader cut off, 4 MiB by default
   */
  readonly maxPendingBytes?: number

  /**
   * Milliseconds flushed writes wait to go out together, off by default
   */
  readonly flushDelay?: number

  /**
   * Inbound bytes held while reads are paused on a socket that can't stop, 1 MiB by default
   */
  readonly maxBacklogBytes?: number

  /**
   * Milliseconds a close waits for queued bytes to go out, 5 seconds by default
   */
  readonly closeTimeout?: number

  /**
   * Builds the outbound side, a stream buffer by default
   */
  readonly outbound?: OutboundFactory

  /**
   * Stops reading while writes are backed up, off by default
   */
  readonly pauseWhenUnwritable?: boolean
}
