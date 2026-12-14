import type { ShardLinkStats } from '../stats/index.ts'

/**
 * Running totals behind the stats
 */
export type LinkTally = Record<
  Exclude<keyof ShardLinkStats, 'departing'>,
  number
>
