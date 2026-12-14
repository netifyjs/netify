import type { ChannelOptions } from '../../channel/options/index.ts'

/**
 * Channel settings an embedded channel takes, its outbound being its own
 */
export type EmbeddedOptions = Omit<ChannelOptions, 'outbound'>
