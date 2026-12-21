import type { PacketCipher } from '../../cipher/index.ts'
import type { ReceiptKind } from '../kind/index.ts'
import type { PeerOptions } from '../options/index.ts'
import { Receipt } from '../receipt/index.ts'

/**
 * Per-peer decryption gate, forgery cap and inbound rate limiter
 * @class
 */
export class PeerGuard {
  /**
   * Whether forged packets went past the cap
   */
  public authFailed: boolean

  /**
   * Failure outcome from the last rejected open call
   */
  public failureReceipt: ReceiptKind

  /**
   * Inbound data packet rate cap per second, 0 for unlimited
   */
  private readonly maxPacketsPerSecond: number

  /**
   * Remaining inbound packet tokens
   */
  private inboundTokens: number

  /**
   * Last timestamp the inbound packet bucket refilled
   */
  private inboundRefilledAt: number

  /**
   * Forged packets allowed before giving up, 0 for unlimited
   */
  private readonly maxAuthFailures: number

  /**
   * Forged packets so far
   */
  private authFailures: number

  /**
   * Starts with a full inbound budget
   * @param options peer rate and authentication settings
   * @param createdAt creation timestamp in ms
   */
  public constructor(options: PeerOptions, createdAt: number) {
    this.authFailed = false
    this.failureReceipt = Receipt.taken
    this.maxPacketsPerSecond = options.maxPacketsPerSecond ?? 0
    this.inboundTokens = this.maxPacketsPerSecond
    this.inboundRefilledAt = createdAt
    this.maxAuthFailures = options.maxAuthFailures ?? 0
    this.authFailures = 0
  }

  /**
   * Opens a sealed packet, or null
   * @param cipher active peer cipher
   * @param bytes sealed packet
   */
  public open(cipher: PacketCipher, bytes: Uint8Array): Uint8Array | null {
    if (this.authFailed) {
      this.failureReceipt = Receipt.refused
      return null
    }

    const replays = cipher.replays
    const opened = cipher.open(bytes)
    if (opened !== null) return opened
    if (cipher.replays !== replays) {
      this.failureReceipt = Receipt.replayed
      return null
    }

    this.recordAuthFailure()
    this.failureReceipt = Receipt.malformed
    return null
  }

  /**
   * Consumes one token from the inbound packet rate limiter
   * @param now current time in ms
   */
  public allowInbound(now: number): boolean {
    const rate = this.maxPacketsPerSecond
    if (rate <= 0) return true

    const elapsed = now - this.inboundRefilledAt
    if (elapsed > 0) {
      this.inboundTokens = Math.min(
        rate,
        this.inboundTokens + (rate * elapsed) / 1000,
      )
      this.inboundRefilledAt = now
    }

    if (this.inboundTokens < 1) return false

    this.inboundTokens -= 1
    return true
  }

  /**
   * Counts one forged packet towards the cap
   */
  private recordAuthFailure(): void {
    this.authFailures += 1
    if (this.maxAuthFailures > 0 && this.authFailures >= this.maxAuthFailures) {
      this.authFailed = true
    }
  }
}
