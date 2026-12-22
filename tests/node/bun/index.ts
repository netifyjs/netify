import { TestPlatform } from '../platform/index.ts'

export { RedisClient } from '../redis/index.ts'

/**
 * Bun as the tests see it
 */
export const Bun: TestPlatform = new TestPlatform()
