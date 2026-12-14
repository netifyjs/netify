import type { Channel } from '../connection/index.ts'

/**
 * Builds a new channel's pipeline
 */
export type ChannelSetup<C extends Channel = Channel> = (channel: C) => void
