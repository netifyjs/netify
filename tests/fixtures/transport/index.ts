import type { Transport } from '../../../src/channel/index.ts'

/**
 * In-memory socket that keeps whatever gets written
 * @class
 */
export class FakeTransport implements Transport {
  /**
   * Always false, it pretends to be a stream
   */
  public readonly datagram: boolean

  /**
   * Pretend peer address
   */
  public readonly remoteAddress: string

  /**
   * Pretend peer port
   */
  public readonly remotePort: number

  /**
   * How many more bytes it'll take before it acts full
   */
  public budget: number

  /**
   * Set once end() is called, writes fail after that
   */
  public ended: boolean

  /**
   * True while the channel has asked it to stop reading
   */
  public paused: boolean

  /**
   * How often pause() was called
   */
  public pauses: number

  /**
   * Everything it took, in order
   */
  private readonly chunks: Uint8Array[]

  /**
   * Unlimited unless the test wants back pressure
   * @param budget bytes to take before acting full
   */
  public constructor(budget = Number.POSITIVE_INFINITY) {
    this.datagram = false
    this.remoteAddress = '127.0.0.1'
    this.remotePort = 9000
    this.budget = budget
    this.ended = false
    this.paused = false
    this.pauses = 0
    this.chunks = []
  }

  /**
   * Takes what fits in the budget and says how much
   * @param bytes what the channel wants to send
   */
  public write(bytes: Uint8Array): number {
    if (this.ended) return -1

    const size = Math.min(bytes.length, this.budget)
    this.chunks.push(bytes.slice(0, size))
    this.budget -= size
    return size
  }

  /**
   * Marks it ended
   */
  public end(): void {
    this.ended = true
  }

  /**
   * Stops reading and bumps the pause count
   */
  public pause(): void {
    this.paused = true
    this.pauses += 1
  }

  /**
   * Starts reading again
   */
  public resume(): void {
    this.paused = false
  }

  /**
   * How many writes reached the socket
   */
  public get writes(): number {
    return this.chunks.length
  }

  /**
   * All written bytes in one flat list
   */
  public written(): number[] {
    return this.chunks.flatMap((chunk: Uint8Array): number[] => [...chunk])
  }

  /**
   * All written bytes decoded as text
   */
  public text(): string {
    return new TextDecoder().decode(Uint8Array.from(this.written()))
  }
}
