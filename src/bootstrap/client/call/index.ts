import type { ChannelSetup } from '../../../channel/setup/index.ts'

/**
 * Per-call options for Bootstrap.connect
 */
export type ConnectCallOptions = {
  /**
   * Cancels the pending connect if aborted
   */
  readonly signal?: AbortSignal

  /**
   * Runs on the channel ahead of the handler
   */
  readonly before?: ChannelSetup
}
