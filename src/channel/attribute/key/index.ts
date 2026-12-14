/**
 * Typed handle for per-channel state, compared by identity rather than name
 * @class
 */
export class AttributeKey<T> {
  /**
   * Only for debugging, two keys with the same name are still different
   */
  public readonly name: string

  /**
   * Type marker for T, never set at runtime
   */
  declare protected readonly type: T

  /**
   * Make one per piece of state and share it as a constant
   * @param name label for debugging
   */
  public constructor(name: string) {
    this.name = name
  }
}
