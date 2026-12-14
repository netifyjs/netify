import type { Channel } from '../../connection/index.ts'

/**
 * Picks which channels in a group something goes to
 */
export type ChannelMatcher = (channel: Channel) => boolean
