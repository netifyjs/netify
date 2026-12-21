import { OutboundQueue } from '../queue/index.ts'

/**
 * Remembers the last pieces joined, for channels that hold the same ones
 * @class
 */
export class JoinedRun {
  /**
   * Run every channel looks in
   */
  public static readonly shared: JoinedRun = new JoinedRun()

  /**
   * Piece the last run started with, or null
   */
  private first: Uint8Array | null

  /**
   * Pieces that went into the run
   */
  private readonly pieces: Uint8Array[]

  /**
   * Those pieces as one array, or null
   */
  private bytes: Uint8Array | null

  /**
   * Starts out empty
   */
  public constructor() {
    this.first = null
    this.pieces = []
    this.bytes = null
  }

  /**
   * Finds the joined bytes for a queue that starts with the same pieces, or null
   * @param ring queue of pieces
   * @param head slot of the oldest piece
   * @param mask ring size less one
   * @param count how many are waiting
   */
  public find(
    ring: readonly Uint8Array[],
    head: number,
    mask: number,
    count: number,
  ): Uint8Array | null {
    if (this.bytes === null || ring[head] !== this.first) return null

    const pieces = this.pieces
    if (pieces.length > count) return null

    for (let index = 1; index < pieces.length; index++) {
      if (ring[(head + index) & mask] !== pieces[index]) return null
    }

    return this.bytes
  }

  /**
   * Notes a run, and keeps it the second time its first piece turns up
   * @param ring queue of pieces
   * @param head slot of the oldest piece
   * @param mask ring size less one
   * @param count how many went into the run
   * @param bytes the pieces as one array
   */
  public note(
    ring: readonly Uint8Array[],
    head: number,
    mask: number,
    count: number,
    bytes: Uint8Array,
  ): void {
    const first = ring[head] ?? null
    const seen = first === this.first

    this.first = first
    this.bytes = null
    this.pieces.length = 0
    if (!seen) return

    for (let index = 0; index < count; index++) {
      const piece = ring[(head + index) & mask]
      if (piece === undefined || piece.length > OutboundQueue.stagingLimit) {
        return
      }

      this.pieces.push(piece)
    }

    this.bytes = bytes
  }
}
