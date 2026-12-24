import { isIPv6 } from 'node:net'

/**
 * Cached group key and active count for one admitted address
 */
type ActiveGroup = {
  /**
   * Normalised peer group key
   */
  readonly group: string

  /**
   * Open connections currently admitted under this raw address
   */
  count: number
}

/**
 * Counts open connections overall and per peer, IPv6 peers by /64
 * @class
 */
export class Admission {
  /**
   * Hextets that make up an IPv6 /64
   */
  private static readonly prefixHextets: number = 4

  /**
   * Hextets in a whole IPv6 address
   */
  private static readonly hextets: number = 8

  /**
   * Open connections allowed at once
   */
  private readonly maxTotal: number

  /**
   * Open connections allowed from one peer
   */
  private readonly maxPerAddress: number

  /**
   * Open connections by peer
   */
  private readonly perAddress: Map<string, number>

  /**
   * Cached group keys for currently open scoped or IPv6 addresses
   */
  private readonly activeGroups: Map<string, ActiveGroup>

  /**
   * Open connections in total
   */
  private open: number

  /**
   * @param maxTotal open connections allowed at once
   * @param maxPerAddress open connections allowed from one peer
   */
  public constructor(maxTotal: number, maxPerAddress: number) {
    this.maxTotal = maxTotal
    this.maxPerAddress = maxPerAddress
    this.perAddress = new Map<string, number>()
    this.activeGroups = new Map<string, ActiveGroup>()
    this.open = 0
  }

  /**
   * Who a peer counts as, its IPv4 address or IPv6 /64
   * @param address the peer's IP
   */
  public static groupOf(address: string): string {
    if (!address.includes(':')) {
      const zone = address.indexOf('%')
      return zone === -1 ? address : address.slice(0, zone)
    }

    const plain = (address.split('%', 1)[0] ?? address).toLowerCase()
    if (!isIPv6(plain)) return plain

    const parts = Admission.hextetsOf(plain)
    if (
      parts[0] === 0 &&
      parts[1] === 0 &&
      parts[2] === 0 &&
      parts[3] === 0 &&
      parts[4] === 0 &&
      parts[5] === 0xffff
    ) {
      const high = parts[6] ?? 0
      const low = parts[7] ?? 0
      return `${String(high >>> 8)}.${String(high & 0xff)}.${String(low >>> 8)}.${String(low & 0xff)}`
    }

    const prefix = parts
      .slice(0, Admission.prefixHextets)
      .map((value: number): string => value.toString(16))
    return `${prefix.join(':')}::/64`
  }

  /**
   * Expands an IPv6 address into its eight numeric hextets
   * @param address IPv6 text without zone id
   */
  private static hextetsOf(address: string): number[] {
    const [front = '', back] = address.split('::')
    const head = front === '' ? [] : front.split(':')
    const tail = back === undefined || back === '' ? [] : back.split(':')
    const expand = (items: string[]): number[] => {
      const out: number[] = []
      for (const item of items) {
        if (item.includes('.')) {
          const octets = item.split('.')
          const a = Number(octets[0] ?? 0)
          const b = Number(octets[1] ?? 0)
          const c = Number(octets[2] ?? 0)
          const d = Number(octets[3] ?? 0)
          out.push((a << 8) | b, (c << 8) | d)
        } else {
          out.push(Number.parseInt(item, 16))
        }
      }

      return out
    }

    const left = expand(head)
    const right = expand(tail)
    const gap = Math.max(Admission.hextets - left.length - right.length, 0)
    return [...left, ...new Array<number>(gap).fill(0), ...right]
  }

  /**
   * Takes a slot for a new connection, false if the peer or server is full
   * @param address the peer's IP
   */
  public admit(address: string): boolean {
    if (this.open >= this.maxTotal) return false

    if (!address.includes(':') && !address.includes('%')) {
      const fromAddress = this.perAddress.get(address) ?? 0
      if (fromAddress >= this.maxPerAddress) return false

      this.open += 1
      this.perAddress.set(address, fromAddress + 1)
      return true
    }

    const cached = this.activeGroups.get(address)
    const group = cached?.group ?? Admission.groupOf(address)
    const fromAddress = this.perAddress.get(group) ?? 0
    if (fromAddress >= this.maxPerAddress) return false

    this.open += 1
    this.perAddress.set(group, fromAddress + 1)
    if (cached !== undefined) {
      cached.count += 1
    } else if (group !== address) {
      this.activeGroups.set(address, { group, count: 1 })
    }

    return true
  }

  /**
   * Frees the slot an admitted connection held
   * @param address the peer's IP, same as admit saw
   */
  public release(address: string): void {
    let group: string
    if (!address.includes(':') && !address.includes('%')) {
      group = address
    } else {
      const cached = this.activeGroups.get(address)
      if (cached !== undefined) {
        group = cached.group
        cached.count -= 1
        if (cached.count <= 0) this.activeGroups.delete(address)
      } else {
        group = Admission.groupOf(address)
      }
    }

    const left = (this.perAddress.get(group) ?? 1) - 1
    this.open -= 1

    if (left <= 0) this.perAddress.delete(group)
    else this.perAddress.set(group, left)
  }
}
