import type { Channel } from '../../../channel/index.ts'

/**
 * Your hook for adding handlers to each new channel, may be async
 */
export type Initializer = (channel: Channel) => void
