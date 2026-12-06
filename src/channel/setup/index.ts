import type { Channel } from '../index.ts'

/**
 * Builds a new channel's pipeline
 */
export type ChannelSetup<C extends Channel = Channel> = (channel: C) => void
