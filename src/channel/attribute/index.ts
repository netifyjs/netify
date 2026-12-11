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

/**
 * Per-channel bag of state that handlers can share
 * @class
 */
export class AttributeMap {
  /**
   * Backing store, created lazily on the first write, or null
   */
  private values: Map<AttributeKey<unknown>, unknown> | null

  /**
   * Starts out empty
   */
  public constructor() {
    this.values = null
  }

  /**
   * Null if nothing's stored under this key
   * @param key which attribute to look up
   */
  public get<T>(key: AttributeKey<T>): T | null {
    const values = this.values
    if (values === null) return null

    const value = values.get(key)
    if (value === undefined && !values.has(key)) return null

    return value as T
  }

  /**
   * Overwrites whatever was there, chainable
   * @param key which attribute to set
   * @param value new value
   */
  public set<T>(key: AttributeKey<T>, value: T): this {
    this.values ??= new Map<AttributeKey<unknown>, unknown>()
    this.values.set(key, value)
    return this
  }

  /**
   * Keeps the existing value if there is one and returns whichever won
   * @param key which attribute to set
   * @param value used only if nothing's there yet
   */
  public setIfAbsent<T>(key: AttributeKey<T>, value: T): T {
    this.values ??= new Map<AttributeKey<unknown>, unknown>()
    if (this.values.has(key)) return this.values.get(key) as T

    this.values.set(key, value)
    return value
  }

  /**
   * True even if the stored value is null or undefined
   * @param key which attribute to check
   */
  public has<T>(key: AttributeKey<T>): boolean {
    return this.values?.has(key) ?? false
  }

  /**
   * False if there was nothing to remove
   * @param key which attribute to clear
   */
  public delete<T>(key: AttributeKey<T>): boolean {
    return this.values?.delete(key) ?? false
  }
}
