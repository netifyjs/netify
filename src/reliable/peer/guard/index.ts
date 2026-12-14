import type { PacketCipher } from '../../cipher/index.ts'
import type { ReceiptKind } from '../kind/index.ts'
import type { PeerOptions } from '../options/index.ts'
import { Receipt } from '../receipt/index.ts'

/**
 * Per-peer decryption gate, bad-packet budget and inbound rate limiter
 * @class
 */
export class PeerGuard {
  /**
   * Default pre-decrypt bad packets tolerated per second
   */
  public static readonly defaultMaxBadPacketsPerSecond: number = 64

  /**
   * Default failed decryptions allowed under one key
   */
  public static readonly defaultMaxAuthFailures: number = 256

  /**
   * Whether authentication failures crossed the peer limit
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
   * Pre-decrypt bad packet budget per second
   */
  private readonly maxBadPacketsPerSecond: number

  /**
   * Authentication failures allowed under one key
   */
  private readonly maxAuthFailures: number

  /**
   * Remaining pre-decrypt bad packet tokens
   */
  private badTokens: number

  /**
   * Last timestamp the bad packet bucket refilled
   */
  private badRefilledAt: number

  /**
   * Total authentication failures recorded on this peer
   */
  private authFailures: number

  /**
   * Fresh rate and integrity limits for one peer
   * @param options peer rate and authentication settings
   * @param createdAt creation timestamp in ms
   */
  public constructor(options: PeerOptions, createdAt: number) {
    this.authFailed = false
    this.failureReceipt = Receipt.taken
    this.maxPacketsPerSecond = options.maxPacketsPerSecond ?? 0
    this.inboundTokens = this.maxPacketsPerSecond
    this.inboundRefilledAt = createdAt
    this.maxBadPacketsPerSecond =
      options.maxBadPacketsPerSecond ?? PeerGuard.defaultMaxBadPacketsPerSecond
    this.maxAuthFailures =
      options.maxAuthFailures ?? PeerGuard.defaultMaxAuthFailures
    this.badTokens = this.maxBadPacketsPerSecond
    this.badRefilledAt = Number.NEGATIVE_INFINITY
    this.authFailures = 0
  }

  /**
   * Opens a sealed data packet against the bad-packet budget, or null
   * @param cipher active peer cipher
   * @param bytes sealed data packet
   * @param now current time in ms
   */
  public open(
    cipher: PacketCipher,
    bytes: Uint8Array,
    now: number,
  ): Uint8Array | null {
    if (this.authFailed) {
      this.failureReceipt = Receipt.refused
      return null
    }

    if (this.maxBadPacketsPerSecond > 0 && !this.hasBadBudget(now)) {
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
   * Authenticates a sealed control packet against the bad-packet budget
   * @param cipher active peer cipher, or null
   * @param bytes sealed control packet
   * @param now current time in ms
   */
  public authenticate(
    cipher: PacketCipher | null,
    bytes: Uint8Array,
    now: number,
  ): ReceiptKind {
    if (cipher === null) return Receipt.taken
    if (this.authFailed) return Receipt.refused
    if (this.maxBadPacketsPerSecond > 0 && !this.hasBadBudget(now)) {
      return Receipt.refused
    }

    const replays = cipher.replays
    const opened = cipher.open(bytes)
    if (opened !== null) return Receipt.taken
    if (cipher.replays !== replays) return Receipt.replayed

    this.recordAuthFailure()
    return Receipt.malformed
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
   * Whether room remains in the pre-decrypt bad-packet budget
   * @param now current time in ms
   */
  private hasBadBudget(now: number): boolean {
    const rate = this.maxBadPacketsPerSecond
    if (!Number.isFinite(this.badRefilledAt)) {
      this.badRefilledAt = now
    } else {
      const elapsed = now - this.badRefilledAt
      if (elapsed > 0) {
        this.badTokens = Math.min(
          rate,
          this.badTokens + (rate * elapsed) / 1000,
        )
        this.badRefilledAt = now
      }
    }

    return this.badTokens >= 1
  }

  /**
   * Charges one failed decryption against the bad-packet budget and integrity cap
   */
  private recordAuthFailure(): void {
    if (this.badTokens > 0) this.badTokens -= 1
    this.authFailures += 1
    if (this.maxAuthFailures > 0 && this.authFailures >= this.maxAuthFailures) {
      this.authFailed = true
    }
  }
}
