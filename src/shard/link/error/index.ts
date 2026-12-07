/**
 * Thrown for a request to a shard with nothing listening at its address
 * @class
 */
export class ShardStoppedError extends Error {
  /**
   * Same message as any shard that's down, told apart by its type
   */
  public constructor() {
    super('Shard is down')

    this.name = 'ShardStoppedError'
  }
}
