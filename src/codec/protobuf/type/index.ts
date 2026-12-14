/**
 * Message type shape needed by ProtobufCodec
 */
export type ProtobufType = {
  /**
   * Starts encoding a message
   * @param message the message object
   */
  encode(message: never): {
    /**
     * Ends encoding and gives the bytes
     */
    finish(): Uint8Array
  }

  /**
   * Reads a message from bytes
   * @param bytes one encoded message
   */
  decode(bytes: Uint8Array): unknown
}
