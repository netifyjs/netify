import { isIPv4, isIPv6 } from 'node:net'

/**
 * Parsed IPv4 CIDR rule
 */
type IPv4Rule = {
  /**
   * Network bits after applying the mask
   */
  readonly network: number

  /**
   * Prefix bitmask
   */
  readonly mask: number
}

/**
 * Parsed IPv6 CIDR rule
 */
type IPv6Rule = {
  /**
   * Network bits after applying the mask
   */
  readonly network: bigint

  /**
   * Prefix bitmask
   */
  readonly mask: bigint
}

/**
 * Matches peer IP addresses against trusted IPv4 and IPv6 CIDR rules
 * @class
 */
export class ProxyTrustList {
  /**
   * Full 128-bit mask for IPv6 CIDR calculations
   */
  private static readonly ipv6AllBits: bigint = (1n << 128n) - 1n

  /**
   * Trusted IPv4 addresses and ranges
   */
  private readonly ipv4Rules: readonly IPv4Rule[]

  /**
   * Trusted IPv6 addresses and ranges
   */
  private readonly ipv6Rules: readonly IPv6Rule[]

  /**
   * Compiles IP addresses and CIDR strings into lookup rules
   * @param entries IPv4 or IPv6 addresses and CIDR ranges
   */
  public constructor(entries: readonly string[]) {
    const ipv4Rules: IPv4Rule[] = []
    const ipv6Rules: IPv6Rule[] = []
    for (const entry of entries) {
      ProxyTrustList.parseRule(entry, ipv4Rules, ipv6Rules)
    }

    this.ipv4Rules = ipv4Rules
    this.ipv6Rules = ipv6Rules
  }

  /**
   * Checks whether an IP address matches any configured trusted proxy
   * @param address peer IP address
   */
  public isTrusted(address: string): boolean {
    if (this.ipv4Rules.length === 0 && this.ipv6Rules.length === 0) return false

    const plain = ProxyTrustList.stripZone(address)
    if (isIPv4(plain)) {
      const value = ProxyTrustList.ipv4ToInt(plain)
      return this.matchesIPv4(value)
    }

    if (!isIPv6(plain)) return false

    const value = ProxyTrustList.ipv6ToBigInt(plain)
    if (this.matchesIPv6(value)) return true

    if (value >> 32n === 0xffffn) {
      return this.matchesIPv4(Number(value & 0xffffffffn))
    }

    return false
  }

  /**
   * Checks a 32-bit IPv4 address against configured rules
   * @param value unsigned 32-bit address
   */
  private matchesIPv4(value: number): boolean {
    for (const rule of this.ipv4Rules) {
      if ((value & rule.mask) >>> 0 === rule.network) return true
    }

    return false
  }

  /**
   * Checks a 128-bit IPv6 address against configured rules
   * @param value unsigned 128-bit address
   */
  private matchesIPv6(value: bigint): boolean {
    for (const rule of this.ipv6Rules) {
      if ((value & rule.mask) === rule.network) return true
    }

    return false
  }

  /**
   * Parses one IP or CIDR entry into the rule lists
   * @param entry address or CIDR string
   * @param ipv4Rules target IPv4 rule list
   * @param ipv6Rules target IPv6 rule list
   */
  private static parseRule(
    entry: string,
    ipv4Rules: IPv4Rule[],
    ipv6Rules: IPv6Rule[],
  ): void {
    const slash = entry.indexOf('/')
    const rawAddress = slash === -1 ? entry : entry.slice(0, slash)
    const rawPrefix = slash === -1 ? null : entry.slice(slash + 1)
    const plain = ProxyTrustList.stripZone(rawAddress)

    if (isIPv4(plain)) {
      const prefix =
        rawPrefix === null ? 32 : ProxyTrustList.parsePrefix(rawPrefix, 32)
      const mask = prefix === 0 ? 0 : (0xffffffff << (32 - prefix)) >>> 0
      const network = (ProxyTrustList.ipv4ToInt(plain) & mask) >>> 0
      ipv4Rules.push({ network, mask })
      return
    }

    if (isIPv6(plain)) {
      const prefix =
        rawPrefix === null ? 128 : ProxyTrustList.parsePrefix(rawPrefix, 128)
      const mask =
        prefix === 0
          ? 0n
          : ProxyTrustList.ipv6AllBits ^ ((1n << BigInt(128 - prefix)) - 1n)
      const address = ProxyTrustList.ipv6ToBigInt(plain)
      const network = address & mask
      ipv6Rules.push({ network, mask })

      if (address >> 32n === 0xffffn && prefix >= 96) {
        const ipv4Prefix = prefix - 96
        const ipv4Mask =
          ipv4Prefix === 0 ? 0 : (0xffffffff << (32 - ipv4Prefix)) >>> 0
        const ipv4Network = (Number(address & 0xffffffffn) & ipv4Mask) >>> 0
        ipv4Rules.push({ network: ipv4Network, mask: ipv4Mask })
      }

      return
    }

    throw new RangeError('Trusted proxy is invalid')
  }

  /**
   * Parses a CIDR prefix length within bounds
   * @param text prefix digits
   * @param maxBits maximum bit count for the IP family
   */
  private static parsePrefix(text: string, maxBits: number): number {
    if (!/^(0|[1-9][0-9]*)$/.test(text)) {
      throw new RangeError('Trusted proxy is invalid')
    }

    const prefix = Number(text)
    if (!Number.isInteger(prefix) || prefix < 0 || prefix > maxBits) {
      throw new RangeError('Trusted proxy is invalid')
    }

    return prefix
  }

  /**
   * Removes an IPv6 zone identifier and lowercases the address
   * @param address raw IP text
   */
  private static stripZone(address: string): string {
    const zone = address.indexOf('%')
    const trimmed = zone === -1 ? address : address.slice(0, zone)

    return trimmed.toLowerCase()
  }

  /**
   * Packs a dotted IPv4 address into an unsigned 32-bit integer
   * @param address validated IPv4 string
   */
  private static ipv4ToInt(address: string): number {
    const parts = address.split('.')
    const first = Number(parts[0] ?? 0)
    const second = Number(parts[1] ?? 0)
    const third = Number(parts[2] ?? 0)
    const fourth = Number(parts[3] ?? 0)

    return ((first << 24) | (second << 16) | (third << 8) | fourth) >>> 0
  }

  /**
   * Packs an IPv6 address into a 128-bit unsigned bigint
   * @param address validated IPv6 string without zone id
   */
  private static ipv6ToBigInt(address: string): bigint {
    const [front = '', back] = address.split('::')
    const head = front === '' ? [] : front.split(':')
    const tail = back === undefined || back === '' ? [] : back.split(':')

    const expand = (items: readonly string[]): number[] => {
      const out: number[] = []
      for (const item of items) {
        if (item.includes('.')) {
          const ipv4 = ProxyTrustList.ipv4ToInt(item)
          out.push((ipv4 >>> 16) & 0xffff, ipv4 & 0xffff)
        } else {
          out.push(Number.parseInt(item, 16))
        }
      }

      return out
    }

    const left = expand(head)
    const right = expand(tail)
    const gap = Math.max(8 - left.length - right.length, 0)
    const hextets = [...left, ...new Array<number>(gap).fill(0), ...right]

    let value = 0n
    for (const part of hextets) {
      value = (value << 16n) | BigInt(part & 0xffff)
    }

    return value
  }
}
