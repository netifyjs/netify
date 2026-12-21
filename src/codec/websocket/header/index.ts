/**
 * Lays out the RFC 6455 bytes in front of a payload
 * @class
 */
export class WebSocketFrameHeader {
  /**
   * One stateless instance for everyone
   */
  public static readonly shared: WebSocketFrameHeader =
    new WebSocketFrameHeader()

  /**
   * Bytes in front of the mask key for a payload
   * @param length payload byte count
   */
  public size(length: number): 2 | 4 | 10 {
    return length < 126 ? 2 : length <= 0xffff ? 4 : 10
  }

  /**
   * Writes the 2, 4 or 10 bytes in front of the mask key and returns how many
   * @param target buffer receiving the header
   * @param offset first header byte in target
   * @param finalFragment FIN bit
   * @param opcode four-bit opcode
   * @param masked MASK bit
   * @param length payload byte count
   */
  public write(
    target: Uint8Array,
    offset: number,
    finalFragment: boolean,
    opcode: number,
    masked: boolean,
    length: number,
  ): number {
    const mask = masked ? 0x80 : 0
    target[offset] = (finalFragment ? 0x80 : 0) | opcode
    if (length < 126) {
      target[offset + 1] = mask | length
      return 2
    }

    if (length <= 0xffff) {
      target[offset + 1] = mask | 126
      target[offset + 2] = length >>> 8
      target[offset + 3] = length & 0xff
      return 4
    }

    target[offset + 1] = mask | 127
    const high = Math.floor(length / 0x100000000)
    const low = length >>> 0
    target[offset + 2] = (high >>> 24) & 0xff
    target[offset + 3] = (high >>> 16) & 0xff
    target[offset + 4] = (high >>> 8) & 0xff
    target[offset + 5] = high & 0xff
    target[offset + 6] = (low >>> 24) & 0xff
    target[offset + 7] = (low >>> 16) & 0xff
    target[offset + 8] = (low >>> 8) & 0xff
    target[offset + 9] = low & 0xff
    return 10
  }
}
