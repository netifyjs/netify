/**
 * Packer shape needed by MessagePackCodec
 */
export type MessagePacker = {
  /**
   * Turns a value into MessagePack bytes
   * @param value anything MessagePack can hold
   */
  pack(value: never): Uint8Array

  /**
   * Reads a value back
   * @param bytes one encoded value
   */
  unpack(bytes: Uint8Array): unknown
}
