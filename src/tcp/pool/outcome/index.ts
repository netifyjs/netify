import type { Channel } from '../../../channel/index.ts'

/**
 * Outcome of a single outbound dial attempt
 */
export type DialOutcome = {
  /**
   * Connected channel, or null
   */
  readonly channel: Channel | null

  /**
   * Failure thrown during connect, or null
   */
  readonly error: unknown

  /**
   * Whether the dial timeout fired
   */
  readonly timedOut: boolean
}
