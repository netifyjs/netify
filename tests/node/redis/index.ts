/**
 * Stands in for Bun's Redis client, which Node lacks
 * @class
 */
export class RedisClient {
  /**
   * Turns a command away
   */
  public send(): never {
    throw new Error('Redis needs Bun')
  }
}
