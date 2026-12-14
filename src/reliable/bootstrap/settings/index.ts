import type { ReliableOptions } from '../../handler/index.ts'

/**
 * ReliableOptions without the role and server
 */
export type ReliableSettings = Omit<ReliableOptions, 'role' | 'server'>
