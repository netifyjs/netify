/**
 * Shape of the lazily loaded bun:jsc module
 */
export type BunJscModule = {
  /**
   * Serializes a JavaScript value
   */
  readonly serialize: (value: unknown) => ArrayBuffer | SharedArrayBuffer

  /**
   * Deserializes a previously serialized payload
   */
  readonly deserialize: (bytes: Uint8Array) => unknown
}
