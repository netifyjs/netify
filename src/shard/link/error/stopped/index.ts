import { ShardDownError } from '../down/index.ts'

/**
 * Thrown for a request to a shard with nothing listening at its address
 * @class
 */
export class ShardStoppedError extends ShardDownError {
  /**
   * Same message as any shard that's down, told apart by its type
   */
  public constructor() {
    super()

    this.name = 'ShardStoppedError'
  }
}
