import type { ShardRouterStats } from '../dispatch/index.ts'

/**
 * Running totals behind the stats
 */
export type RouteTally = Record<Exclude<keyof ShardRouterStats, 'held'>, number>
