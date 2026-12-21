import type { LookupAddress } from 'node:dns'
import { lookup } from 'node:dns/promises'
import { isIPv4, isIPv6 } from 'node:net'

import { Admission } from '../../bootstrap/admission/index.ts'

/**
 * A server's host, spelt the way sockets report it
 * @class
 */
export class ServerHost {
  /**
   * Its canonical IP, or null for a name
   */
  public readonly address: string | null

  /**
   * What the caller passed in
   */
  private readonly hostname: string

  /**
   * @param hostname a name or an IP in any spelling
   */
  public constructor(hostname: string) {
    this.address = ServerHost.canonical(hostname)
    this.hostname = hostname
  }

  /**
   * Looks up its IP, preferring IPv4
   */
  public async resolve(): Promise<string> {
    if (this.address !== null) return ServerHost.unmapped(this.address)

    const found = await lookup(this.hostname, { all: true })
    const first =
      found.find((entry: LookupAddress): boolean => entry.family === 4) ??
      found[0]
    if (first === undefined) throw new Error('Host was not found')

    return ServerHost.unmapped(first.address)
  }

  /**
   * An IP as a socket would report it, or null
   * @param hostname an IP in any spelling
   */
  private static canonical(hostname: string): string | null {
    if (isIPv4(hostname)) return hostname
    if (!isIPv6(hostname)) return null

    const [address = '', zone] = hostname.split('%')
    const short = new URL(`http://[${address}]`).hostname.slice(1, -1)
    const group = Admission.groupOf(short)
    const canonical = isIPv4(group) ? `::ffff:${group}` : short

    return zone === undefined ? canonical : `${canonical}%${zone}`
  }

  /**
   * The IPv4 address inside a mapped one, or the address as it is
   * @param address a canonical IP
   */
  private static unmapped(address: string): string {
    const group = Admission.groupOf(address)

    return isIPv4(group) ? group : address
  }
}
