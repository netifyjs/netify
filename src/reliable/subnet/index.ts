import { isIPv6 } from 'node:net'

/**
 * Running counts by host, with IPv6 hosts sharing their /64
 * @class
 */
export class SubnetTally {
  /**
   * Groups of an IPv6 address that make up its /64
   */
  private static readonly prefixGroups: number = 4

  /**
   * Groups in a whole IPv6 address
   */
  private static readonly allGroups: number = 8

  /**
   * Prefix of an IPv4 address carried in IPv6
   */
  private static readonly mapped: string = '::ffff:'

  /**
   * Counts by subnet key
   */
  private readonly counts: Map<string, number>

  /**
   * Starts with nothing counted
   */
  public constructor() {
    this.counts = new Map<string, number>()
  }

  /**
   * Key an address counts under, the IP itself for IPv4 and its /64 for IPv6
   * @param hostname an IP the socket reported
   */
  public static keyOf(hostname: string): string {
    if (!isIPv6(hostname)) return hostname

    const zone = hostname.indexOf('%')
    const address = (
      zone < 0 ? hostname : hostname.slice(0, zone)
    ).toLowerCase()
    if (address.startsWith(SubnetTally.mapped) && address.includes('.')) {
      return address.slice(SubnetTally.mapped.length)
    }

    const prefix = SubnetTally.groupsOf(address).slice(
      0,
      SubnetTally.prefixGroups,
    )
    return `${prefix.join(':')}::/64`
  }

  /**
   * Every group of an IPv6 address written out, without leading zeros
   * @param address an IPv6 address with no zone
   */
  private static groupsOf(address: string): string[] {
    const [head = '', tail] = address.split('::')
    const left = head === '' ? [] : head.split(':')
    const right = tail === undefined || tail === '' ? [] : tail.split(':')
    const dotted = right.at(-1)?.includes('.') === true ? 1 : 0
    const missing = SubnetTally.allGroups - left.length - right.length - dotted
    const zeros = new Array<string>(Math.max(missing, 0)).fill('0')

    return [...left, ...zeros, ...right].map((group: string): string =>
      group.includes('.') ? group : Number.parseInt(group, 16).toString(16),
    )
  }

  /**
   * What's counted against an address's subnet
   * @param hostname an IP the socket reported
   */
  public count(hostname: string): number {
    return this.counts.get(SubnetTally.keyOf(hostname)) ?? 0
  }

  /**
   * Moves an address's subnet count up or down
   * @param hostname an IP the socket reported
   * @param change how much to add, negative to take away
   */
  public add(hostname: string, change: number): void {
    const key = SubnetTally.keyOf(hostname)
    const total = (this.counts.get(key) ?? 0) + change

    if (total > 0) this.counts.set(key, total)
    else this.counts.delete(key)
  }

  /**
   * Forgets every count
   */
  public clear(): void {
    this.counts.clear()
  }
}
