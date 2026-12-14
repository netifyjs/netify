import { randomBytes, timingSafeEqual } from 'node:crypto'

import type { PacketAddress } from '../../datagram/packet/index.ts'
import { Runtime } from '../../runtime/index.ts'
import { cookieSize } from '../packet/index.ts'
import { SubnetTally } from '../subnet/index.ts'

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
   * Cookies one host may spend per stretch by default
   */
  public static readonly hostCapacity = 256

  /**
   * Bytes digest needs to write into
   */
  private static readonly digestSize: number = 64

  /**
   * Random per-server HMAC secret
   */
  private readonly secret: Uint8Array

  /**
   * Reused input buffer
   */
  private readonly input: Buffer

  /**
   * Reused digest output
   */
  private readonly output: Uint8Array

  /**
   * Cookies each host may spend per stretch
   */
  private readonly perHost: number

  /**
   * Cookies spent this stretch by host, or by /64 for IPv6
   */
  private readonly hosts: SubnetTally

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
   * @param perHost cookies each host may spend per stretch
   */
  public constructor(perHost: number = CookieJar.hostCapacity) {
    this.secret = randomBytes(32)
    this.input = Buffer.alloc(10)
    this.output = new Uint8Array(CookieJar.digestSize)
    this.perHost = perHost
    this.hosts = new SubnetTally()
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
    return Buffer.from(this.sign(address, salt, time))
  }

  /**
   * Writes the cookie for this client directly into a buffer
   * @param address where the client is
   * @param salt the client's handshake number
   * @param time seconds the cookie was issued at
   * @param target destination buffer
   * @param offset starting byte index in target
   */
  public issueInto(
    address: PacketAddress,
    salt: number,
    time: number,
    target: Uint8Array,
    offset: number,
  ): void {
    const digest = this.compute(address, salt, time)
    for (let index = 0; index < cookieSize; index++) {
      target[offset + index] = digest[index] ?? 0
    }
  }

  /**
   * Spends a cookie, false if the jar or the sender's share of it is full
   * @param cookie the bytes a client sent back
   * @param address where the client is, or null to skip its share
   */
  public spend(
    cookie: Uint8Array,
    address: PacketAddress | null = null,
  ): boolean {
    this.turn()
    if (this.spent.size >= CookieJar.capacity) return false
    if (address !== null && !this.charge(address)) return false

    this.spent.add(CookieJar.keyOf(cookie))
    return true
  }

  /**
   * Counts a spend against the sender's host, false if it's used its share
   * @param address where the client is
   */
  private charge(address: PacketAddress): boolean {
    return this.hosts.tryIncrement(address.hostname, this.perHost)
  }

  /**
   * The cookie for this client at this time, in the reused output
   * @param address where the client is
   * @param salt the client's handshake number
   * @param time seconds the cookie was issued at
   */
  private sign(address: PacketAddress, salt: number, time: number): Uint8Array {
    return this.compute(address, salt, time).subarray(0, cookieSize)
  }

  /**
   * Computes the HMAC digest into the reused output buffer
   * @param address where the client is
   * @param salt the client's handshake number
   * @param time seconds the cookie was issued at
   */
  private compute(
    address: PacketAddress,
    salt: number,
    time: number,
  ): Uint8Array {
    const input = this.input
    input.writeUInt32BE(salt >>> 0, 0)
    input.writeUInt32BE(time >>> 0, 4)
    input.writeUInt16BE(address.port & 0xffff, 8)

    const output = this.output
    Runtime.current.hmacSha256Into(
      this.secret,
      [input, address.hostname],
      output,
    )

    return output
  }

  /**
   * Forgets expired cookies
   */
  private turn(): void {
    const age = CookieJar.now() - this.turnedAt
    if (age <= CookieJar.lifetime) return

    this.older = age > 2 * CookieJar.lifetime ? new Set<string>() : this.spent
    this.spent = new Set<string>()
    this.hosts.clear()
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

    if (!timingSafeEqual(this.sign(address, salt, time), cookie)) return false

    const key = CookieJar.keyOf(cookie)
    return !this.spent.has(key) && !this.older.has(key)
  }
}
