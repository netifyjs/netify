import { Admission } from '../../bootstrap/admission/index.ts'

/**
 * Running counts by host, with IPv6 hosts sharing their /64
 * @class
 */
export class SubnetTally {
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
    return Admission.groupOf(hostname)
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
