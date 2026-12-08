import { isIPv6 } from 'node:net'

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
    this.open = 0
  }

  /**
   * Who a peer counts as, its IPv4 address or IPv6 /64
   * @param address the peer's IP
   */
  public static groupOf(address: string): string {
    const plain = address.split('%', 1)[0] ?? address
    if (!isIPv6(plain) || plain.includes('.')) return plain

    const [front = '', back] = plain.split('::')
    const head = front === '' ? [] : front.split(':')
    const tail = back === undefined || back === '' ? [] : back.split(':')
    const gap = Admission.hextets - head.length - tail.length
    const full = [...head, ...new Array<string>(gap).fill('0'), ...tail]

    const prefix = full
      .slice(0, Admission.prefixHextets)
      .map((hextet: string): string => Number.parseInt(hextet, 16).toString(16))
    return `${prefix.join(':')}::/64`
  }

  /**
   * Takes a slot for a new connection, false if the peer or server is full
   * @param address the peer's IP
   */
  public admit(address: string): boolean {
    const group = Admission.groupOf(address)
    const fromAddress = this.perAddress.get(group) ?? 0
    if (this.open >= this.maxTotal || fromAddress >= this.maxPerAddress) {
      return false
    }

    this.open += 1
    this.perAddress.set(group, fromAddress + 1)
    return true
  }

  /**
   * Frees the slot an admitted connection held
   * @param address the peer's IP, same as admit saw
   */
  public release(address: string): void {
    const group = Admission.groupOf(address)
    const left = (this.perAddress.get(group) ?? 1) - 1
    this.open -= 1

    if (left <= 0) this.perAddress.delete(group)
    else this.perAddress.set(group, left)
  }
}
