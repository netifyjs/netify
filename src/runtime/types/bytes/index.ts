/**
 * Byte encoding, decoding and copying helpers
 */
export type RuntimeBytes = {
  /**
   * Decodes a UTF-8 range from a byte array
   * @param bytes source array
   * @param start starting offset
   * @param end exclusive ending offset
   */
  utf8Slice(bytes: Uint8Array, start: number, end: number): string

  /**
   * Encodes UTF-8 into a byte array
   * @param target destination array
   * @param text string to encode
   * @param offset starting offset
   * @param length byte cap
   */
  utf8Write(
    target: Uint8Array,
    text: string,
    offset: number,
    length: number,
  ): number

  /**
   * Decodes a Latin-1 range from a byte array
   * @param bytes source array
   * @param start starting offset
   * @param end exclusive ending offset
   */
  latin1Slice(bytes: Uint8Array, start: number, end: number): string

  /**
   * Encodes Latin-1 into a byte array
   * @param target destination array
   * @param text string to encode
   * @param offset starting offset
   * @param length byte cap
   */
  latin1Write(
    target: Uint8Array,
    text: string,
    offset: number,
    length: number,
  ): number

  /**
   * Copies a byte range from one array into another
   * @param source array to read from
   * @param target array to write into
   * @param targetStart destination offset
   * @param sourceStart source starting offset
   * @param sourceEnd source exclusive ending offset
   */
  copyRange(
    source: Uint8Array,
    target: Uint8Array,
    targetStart: number,
    sourceStart: number,
    sourceEnd: number,
  ): number

  /**
   * Encodes bytes as standard base64
   * @param bytes raw bytes
   */
  toBase64(bytes: Uint8Array): string

  /**
   * Decodes strict standard base64 into bytes
   * @param text base64 string
   */
  fromBase64(text: string): Uint8Array
}
