/**
 * Thrown for anything sent to a shard that can't be reached
 * @class
 */
export class ShardDownError extends Error {
  /**
   * Same message for every way a shard goes away
   */
  public constructor() {
    super('Shard is down')

    this.name = 'ShardDownError'
  }
}
