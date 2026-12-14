import type { Transport } from '../../channel/transport/contract/index.ts'

/**
 * A socket that goes nowhere, for channels driven by hand
 * @class
 */
export class EmbeddedTransport implements Transport {
  /**
   * Stands in for the peer's address
   */
  public readonly remoteAddress: string

  /**
   * Stands in for the peer's port
   */
  public readonly remotePort: number

  /**
   * Whether the channel hung up
   */
  public ended: boolean

  /**
   * Starts open
   */
  public constructor() {
    this.remoteAddress = 'embedded'
    this.remotePort = 0
    this.ended = false
  }

  /**
   * Drops the bytes
   * @param bytes what the channel sent
   */
  public write(bytes: Uint8Array): number {
    return bytes.length
  }

  /**
   * Notes the hang up
   */
  public end(): void {
    this.ended = true
  }

  /**
   * Always pauses
   */
  public pause(): boolean {
    return true
  }

  /**
   * Nothing to resume
   */
  public resume(): void {
    return undefined
  }
}
