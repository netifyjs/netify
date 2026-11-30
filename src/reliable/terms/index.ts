import type { LaneOptions } from '../lane/index.ts'
import { readUint32, writeUint32 } from '../handshake/index.ts'

/**
 * Limits one end offers in the handshake
 * @class
 */
export class Terms {
  /**
   * Bytes it takes up in a packet
   */
  public static readonly size = 12

  /**
   * Reliable messages it holds per lane
   */
  public readonly window: number

  /**
   * Biggest packet it takes
   */
  public readonly mtu: number

  /**
   * Biggest reassembled message
   */
  public readonly maxMessageSize: number

  /**
   * Hash of its lane settings
   */
  public readonly layout: number

  /**
   * Usually built by Terms.of or Terms.read
   * @param window reliable messages held per lane
   * @param mtu biggest packet
   * @param maxMessageSize biggest joined message
   * @param layout hash of the lane settings
   */
  public constructor(
    window: number,
    mtu: number,
    maxMessageSize: number,
    layout: number,
  ) {
    this.window = window
    this.mtu = mtu
    this.maxMessageSize = maxMessageSize
    this.layout = layout
  }

  /**
   * Terms from the handler's settings
   * @param lanes lane settings
   * @param window reliable messages held per lane
   * @param mtu biggest packet
   * @param maxMessageSize biggest joined message
   */
  public static of(
    lanes: readonly LaneOptions[],
    window: number,
    mtu: number,
    maxMessageSize: number,
  ): Terms {
    return new Terms(window, mtu, maxMessageSize, Terms.hash(lanes))
  }

  /**
   * Terms read from a handshake packet
   * @param bytes the packet
   * @param offset where the terms start
   */
  public static read(bytes: Uint8Array, offset: number): Terms {
    return new Terms(
      ((bytes[offset] ?? 0) << 8) | (bytes[offset + 1] ?? 0),
      ((bytes[offset + 2] ?? 0) << 8) | (bytes[offset + 3] ?? 0),
      readUint32(bytes, offset + 4),
      readUint32(bytes, offset + 8),
    )
  }

  /**
   * FNV-1a of each lane's delivery mode
   * @param lanes lane settings
   */
  private static hash(lanes: readonly LaneOptions[]): number {
    let hash = 0x811c9dc5

    for (const lane of lanes) {
      for (const character of `${lane.delivery};`) {
        hash = Math.imul(hash ^ (character.codePointAt(0) ?? 0), 0x01000193)
      }
    }

    return hash >>> 0
  }

  /**
   * Writes the terms into a packet
   * @param bytes the packet
   * @param offset where the terms start
   */
  public write(bytes: Uint8Array, offset: number): void {
    bytes[offset] = this.window >>> 8
    bytes[offset + 1] = this.window & 0xff
    bytes[offset + 2] = this.mtu >>> 8
    bytes[offset + 3] = this.mtu & 0xff
    writeUint32(bytes, offset + 4, this.maxMessageSize)
    writeUint32(bytes, offset + 8, this.layout)
  }

  /**
   * Why these terms can't be used, or null
   */
  public refusal(): string | null {
    if (this.window < 1 || this.window > 16_384) return 'Window is out of range'
    if (this.mtu < 256 || this.mtu > 65_507) return 'MTU is out of range'
    if (this.maxMessageSize < 1) return 'Message size is out of range'

    return null
  }

  /**
   * Whether both ends set their lanes up the same way
   * @param theirs the other end's terms
   */
  public matches(theirs: Terms): boolean {
    return this.layout === theirs.layout
  }

  /**
   * The smaller of each limit
   * @param theirs the other end's terms
   */
  public meet(theirs: Terms): Terms {
    return new Terms(
      Math.min(this.window, theirs.window),
      Math.min(this.mtu, theirs.mtu),
      Math.min(this.maxMessageSize, theirs.maxMessageSize),
      this.layout,
    )
  }
}
