import { createHmac, randomBytes, timingSafeEqual } from 'node:crypto'

import type { PacketAddress } from '../../datagram/packet/index.ts'
import { cookieSize } from '../packet/index.ts'

/**
 * Hands out and checks connect cookies without keeping any state per client
 * @class
 */
export class CookieJar {
  /**
   * Seconds a cookie stays good for
   */
  public static readonly lifetime = 30

  /**
   * Used cookies remembered per stretch
   */
  public static readonly capacity = 262_144

  /**
   * Random per server
   */
  private readonly secret: Buffer

  /**
   * Reused input buffer
   */
  private readonly input: Buffer

  /**
   * Cookies already used in this stretch
   */
  private spent: Set<string>

  /**
   * Cookies used in the stretch before
   */
  private older: Set<string>

  /**
   * Second the current stretch started at
   */
  private turnedAt: number

  /**
   * Picks a fresh secret
   */
  public constructor() {
    this.secret = randomBytes(32)
    this.input = Buffer.alloc(10)
    this.spent = new Set<string>()
    this.older = new Set<string>()
    this.turnedAt = CookieJar.now()
  }

  /**
   * Current time in whole seconds
   */
  public static now(): number {
    return Math.floor(Date.now() / 1000) >>> 0
  }

  /**
   * The cookie for this client at this time
   * @param address where the client is
   * @param salt the client's handshake number
   * @param time seconds the cookie was issued at
   */
  public issue(address: PacketAddress, salt: number, time: number): Buffer {
    const input = this.input
    input.writeUInt32BE(salt >>> 0, 0)
    input.writeUInt32BE(time >>> 0, 4)
    input.writeUInt16BE(address.port & 0xffff, 8)

    return createHmac('sha256', this.secret)
      .update(input)
      .update(address.hostname)
      .digest()
      .subarray(0, cookieSize)
  }

  /**
   * Spends a cookie, false if full
   * @param cookie the bytes a client sent back
   */
  public spend(cookie: Uint8Array): boolean {
    this.turn()
    if (this.spent.size >= CookieJar.capacity) return false

    this.spent.add(CookieJar.keyOf(cookie))
    return true
  }

  /**
   * Forgets expired cookies
   */
  private turn(): void {
    const age = CookieJar.now() - this.turnedAt
    if (age <= CookieJar.lifetime) return

    this.older = age > 2 * CookieJar.lifetime ? new Set<string>() : this.spent
    this.spent = new Set<string>()
    this.turnedAt = CookieJar.now()
  }

  /**
   * Cookie key for the spent sets
   * @param cookie raw bytes
   */
  private static keyOf(cookie: Uint8Array): string {
    return Buffer.from(
      cookie.buffer,
      cookie.byteOffset,
      cookie.byteLength,
    ).toString('latin1')
  }

  /**
   * Whether a returned cookie checks out
   * @param address where the client is
   * @param salt the client's handshake number
   * @param time seconds the cookie claims it was issued at
   * @param cookie the bytes it sent back
   */
  public verify(
    address: PacketAddress,
    salt: number,
    time: number,
    cookie: Uint8Array,
  ): boolean {
    const age = CookieJar.now() - time
    if (age < 0 || age > CookieJar.lifetime) return false

    if (!timingSafeEqual(this.issue(address, salt, time), cookie)) return false

    const key = CookieJar.keyOf(cookie)
    return !this.spent.has(key) && !this.older.has(key)
  }
}
