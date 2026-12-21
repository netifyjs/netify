import type { ShardLinkStats } from '../hub/index.ts'

/**
 * Running totals behind the stats
 */
export type LinkTally = Record<
  Exclude<keyof ShardLinkStats, 'departing'>,
  number
>
