import type { Channel } from '../../../channel/index.ts'

/**
 * How a dispatcher tells its bootstrap a connection worked or didn't
 */
export type DispatcherEvents = {
  /**
   * Runs on a fresh channel before setup
   * @param channel not active yet
   */
  accepted?(channel: Channel): void

  /**
   * Fires after the initializer has run and the channel is live
   * @param channel ready to use
   */
  opened(channel: Channel): void

  /**
   * Fires for a channel that never became active
   * @param error connect error, close reason or setup failure
   */
  failed(error: Error): void

  /**
   * Fires in place of failed for a socket whose channel couldn't be built
   * @param error what the options or socket threw
   */
  unbuilt?(error: Error): void

  /**
   * Gets a say before a channel is built, false turns the socket away
   * @param address the peer's IP
   */
  admit?(address: string): boolean

  /**
   * Fires once an admitted connection has gone
   * @param address the peer's IP, same as admit saw
   */
  release?(address: string): void
}
