import type { Channel } from '../../../channel/index.ts'

/**
 * Optional hooks for watching the connection come and go
 */
export type ReconnectEvents = {
  /**
   * Every successful connect, including after a reconnect
   * @param channel the new live channel
   */
  onConnect?(channel: Channel): void

  /**
   * The channel closed, a retry is about to be scheduled
   * @param channel the one that just went
   */
  onDisconnect?(channel: Channel): void

  /**
   * Fires just before the wait, good for logging
   * @param attempt counts from 1 and resets after a good connect
   * @param delay wait in ms
   * @param error why the last try failed
   */
  onRetry?(attempt: number, delay: number, error: unknown): void
}
