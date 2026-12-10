/**
 * One header as a name and value pair
 */
export type HeaderEntry = readonly [name: string, value: string]

/**
 * Numbers are fine too, they get turned into strings
 */
export type HeaderValue = string | number

/**
 * One header as kept internally
 */
type StoredHeader = {
  /**
   * Lowercased name used for lookups
   */
  readonly key: string

  /**
   * Original spelling, kept for writing out
   */
  readonly name: string

  /**
   * Value as a string
   */
  readonly value: string
}

/**
 * HTTP headers that keep their order, ignore case and allow repeats
 * @class
 */
export class HttpHeaders implements Iterable<HeaderEntry> {
  /**
   * Lookup table for RFC 9110 token characters
   */
  public static readonly tokenTable: Uint8Array = ((): Uint8Array => {
    const table = new Uint8Array(128)
    const allowed =
      "!#$%&'*+-.^_`|~0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
    for (let index = 0; index < allowed.length; index++) {
      table[allowed.charCodeAt(index)] = 1
    }

    return table
  })()

  /**
   * Pre-validated lowercase keys for common header spellings
   */
  private static readonly knownNames: ReadonlyMap<string, string> = new Map<
    string,
    string
  >([
    ['Content-Type', 'content-type'],
    ['content-type', 'content-type'],
    ['Content-Length', 'content-length'],
    ['content-length', 'content-length'],
    ['Host', 'host'],
    ['host', 'host'],
    ['Connection', 'connection'],
    ['connection', 'connection'],
    ['Transfer-Encoding', 'transfer-encoding'],
    ['transfer-encoding', 'transfer-encoding'],
    ['Expect', 'expect'],
    ['expect', 'expect'],
    ['User-Agent', 'user-agent'],
    ['user-agent', 'user-agent'],
    ['Accept', 'accept'],
    ['accept', 'accept'],
    ['Accept-Encoding', 'accept-encoding'],
    ['accept-encoding', 'accept-encoding'],
    ['Cache-Control', 'cache-control'],
    ['cache-control', 'cache-control'],
    ['Date', 'date'],
    ['date', 'date'],
    ['Server', 'server'],
    ['server', 'server'],
    ['Location', 'location'],
    ['location', 'location'],
    ['Origin', 'origin'],
    ['origin', 'origin'],
    ['Upgrade', 'upgrade'],
    ['upgrade', 'upgrade'],
    ['Authorization', 'authorization'],
    ['authorization', 'authorization'],
  ])

  /**
   * Bit for Content-Length in the special header mask
   */
  private static readonly bitContentLength: number = 1

  /**
   * Bit for Transfer-Encoding in the special header mask
   */
  private static readonly bitTransferEncoding: number = 2

  /**
   * Bit for Expect in the special header mask
   */
  private static readonly bitExpect: number = 4

  /**
   * Bit for Connection in the special header mask
   */
  private static readonly bitConnection: number = 8

  /**
   * Every header in the order it was added
   */
  private readonly list: StoredHeader[]

  /**
   * Bitmask tracking Content-Length, Transfer-Encoding, Expect and Connection
   */
  private special: number

  /**
   * Exact ASCII wire byte length of every header, or -1 if non-ASCII is present
   */
  private wireSize: number

  /**
   * Starts with the given entries, checking each one
   * @param entries headers to start with
   */
  public constructor(entries?: Iterable<HeaderEntry>) {
    this.list = []
    this.special = 0
    this.wireSize = 0

    if (entries !== undefined) {
      for (const [name, value] of entries) this.add(name, value)
    }
  }

  /**
   * True if the name is a valid HTTP token
   * @param name name to check
   */
  public static isValidName(name: string): boolean {
    const length = name.length
    if (length === 0) return false

    const table = HttpHeaders.tokenTable
    for (let index = 0; index < length; index++) {
      const code = name.charCodeAt(index)
      if (code >= 128 || table[code] !== 1) return false
    }

    return true
  }

  /**
   * True unless the value has a control character other than a tab
   * @param value value to check
   */
  public static isValidValue(value: string): boolean {
    for (let index = 0; index < value.length; index++) {
      const code = value.charCodeAt(index)
      if ((code < 0x20 && code !== 0x09) || code === 0x7f) return false
    }

    return true
  }

  /**
   * Trims spaces and tabs
   * @param text a raw value or list member
   */
  public static trim(text: string): string {
    let start = 0
    let end = text.length

    while (start < end && HttpHeaders.isBlank(text.charCodeAt(start))) {
      start += 1
    }

    while (end > start && HttpHeaders.isBlank(text.charCodeAt(end - 1))) {
      end -= 1
    }

    return start === 0 && end === text.length ? text : text.slice(start, end)
  }

  /**
   * Space or tab
   * @param code character to check
   */
  private static isBlank(code: number): boolean {
    return code === 0x20 || code === 0x09
  }

  /**
   * How many entries there are, repeats included
   */
  public get size(): number {
    return this.list.length
  }

  /**
   * True if Content-Length is present
   */
  public get hasContentLength(): boolean {
    return (this.special & HttpHeaders.bitContentLength) !== 0
  }

  /**
   * True if Transfer-Encoding is present
   */
  public get hasTransferEncoding(): boolean {
    return (this.special & HttpHeaders.bitTransferEncoding) !== 0
  }

  /**
   * True if Expect is present
   */
  public get hasExpect(): boolean {
    return (this.special & HttpHeaders.bitExpect) !== 0
  }

  /**
   * True if Connection is present
   */
  public get hasConnection(): boolean {
    return (this.special & HttpHeaders.bitConnection) !== 0
  }

  /**
   * First value for this name, or null
   * @param name any case works
   */
  public get(name: string): string | null {
    const list = this.list
    if (list.length === 0) return null

    const key = HttpHeaders.knownNames.get(name) ?? name.toLowerCase()
    const bit = HttpHeaders.bitOf(key)
    if (bit !== 0 && (this.special & bit) === 0) return null

    for (const header of list) {
      if (header.key === key) return header.value
    }

    return null
  }

  /**
   * Single value for this name, null if absent, or undefined if repeated
   * @param name any case works
   */
  public getOnly(name: string): string | null | undefined {
    const list = this.list
    if (list.length === 0) return null

    const key = HttpHeaders.knownNames.get(name) ?? name.toLowerCase()
    const bit = HttpHeaders.bitOf(key)
    if (bit !== 0 && (this.special & bit) === 0) return null

    let found: string | null = null
    for (const header of list) {
      if (header.key !== key) continue
      if (found !== null) return undefined

      found = header.value
    }

    return found
  }

  /**
   * All values for this name, in order
   * @param name any case works
   */
  public getAll(name: string): string[] {
    const key = name.toLowerCase()
    const values: string[] = []

    for (const header of this.list) {
      if (header.key === key) values.push(header.value)
    }

    return values
  }

  /**
   * True if the name appears at least once
   * @param name any case works
   */
  public has(name: string): boolean {
    return this.get(name) !== null
  }

  /**
   * Looks for a token in a list header like Connection, ignoring case
   * @param name header to search
   * @param token what to look for, such as close
   */
  public hasToken(name: string, token: string): boolean {
    const list = this.list
    if (list.length === 0) return false

    const key = HttpHeaders.knownNames.get(name) ?? name.toLowerCase()
    const bit = HttpHeaders.bitOf(key)
    if (bit !== 0 && (this.special & bit) === 0) return false

    const wanted = token.toLowerCase()

    for (const header of list) {
      if (header.key !== key) continue
      const value = header.value
      if (value.length === wanted.length) {
        if (value.toLowerCase() === wanted) return true
        continue
      }

      if (HttpHeaders.listHas(value, wanted)) return true
    }

    return false
  }

  /**
   * Whether a comma separated value holds a token, ignoring case and spaces
   * @param value the header value
   * @param wanted a lowercase token
   */
  private static listHas(value: string, wanted: string): boolean {
    let start = 0

    while (start <= value.length) {
      let end = value.indexOf(',', start)
      if (end === -1) end = value.length
      if (HttpHeaders.trim(value.slice(start, end)).toLowerCase() === wanted) {
        return true
      }

      start = end + 1
    }

    return false
  }

  /**
   * Splits every value on commas and lowercases the pieces
   * @param name header to split
   */
  public tokens(name: string): string[] {
    const tokens: string[] = []

    for (const value of this.getAll(name)) {
      for (const part of value.split(',')) {
        const token = HttpHeaders.trim(part).toLowerCase()
        if (token !== '') tokens.push(token)
      }
    }

    return tokens
  }

  /**
   * Adds a value after checking it, keeping any existing ones
   * @param name header name
   * @param value string or number
   */
  public add(name: string, value: HeaderValue): this {
    const text = typeof value === 'string' ? value : String(value)
    const key = HttpHeaders.resolveName(name)
    const kind = HttpHeaders.classifyValue(text)
    if (kind === 0) throw new TypeError('Header value is invalid')

    this.pushChecked(key, name, text, kind === 1)
    return this
  }

  /**
   * Adds a header after checking it
   * @param name header name
   * @param value header value
   */
  public append(name: string, value: string): this {
    const key = HttpHeaders.resolveName(name)
    const kind = HttpHeaders.classifyValue(value)
    if (kind === 0) throw new TypeError('Header value is invalid')

    this.pushChecked(key, name, value, kind === 1)
    return this
  }

  /**
   * Adds a header whose name and value bytes were already validated by the decoder
   * @param key lowercase header name
   * @param name original header spelling
   * @param value trimmed header value
   * @param ascii true if every byte of value is 7-bit ASCII
   */
  public appendParsed(
    key: string,
    name: string,
    value: string,
    ascii: boolean,
  ): void {
    this.pushChecked(key, name, value, ascii)
  }

  /**
   * Drops existing values for the name and adds the new ones
   * @param name header name
   * @param value one value or a list of them
   */
  public set(name: string, value: HeaderValue | readonly HeaderValue[]): this {
    if (typeof value !== 'object') {
      const text = typeof value === 'string' ? value : String(value)
      const key = HttpHeaders.resolveName(name)
      const kind = HttpHeaders.classifyValue(text)
      if (kind === 0) throw new TypeError('Header value is invalid')

      const list = this.list
      const bit = HttpHeaders.bitOf(key)
      if (bit === 0 || (this.special & bit) !== 0) {
        let replaced = false
        let delta = 0
        for (let index = 0; index < list.length; index++) {
          const entry = list[index]
          if (entry?.key !== key) continue
          if (!replaced) {
            delta =
              name.length +
              text.length -
              (entry.name.length + entry.value.length)
            list[index] = { key, name, value: text }
            replaced = true
          } else {
            delta -= entry.name.length + entry.value.length + 4
            list.splice(index, 1)
            index -= 1
          }
        }

        if (replaced) {
          if (this.wireSize >= 0) {
            if (kind === 1) this.wireSize += delta
            else this.wireSize = -1
          } else if (kind === 1) {
            this.recomputeWire()
          }

          return this
        }
      }

      this.pushChecked(key, name, text, kind === 1)
      return this
    }

    this.remove(name)
    for (const item of value) this.add(name, item)
    return this
  }

  /**
   * Drops every entry with this name
   * @param name any case works
   */
  public remove(name: string): this {
    const key = HttpHeaders.knownNames.get(name) ?? name.toLowerCase()
    const bit = HttpHeaders.bitOf(key)
    if (bit !== 0 && (this.special & bit) === 0) return this

    let removed = false
    for (let index = this.list.length - 1; index >= 0; index--) {
      if (this.list[index]?.key === key) {
        this.list.splice(index, 1)
        removed = true
      }
    }

    if (removed) {
      if (bit !== 0) this.special &= ~bit
      this.recomputeWire()
    }

    return this
  }

  /**
   * Empties the lot
   */
  public clear(): this {
    this.list.length = 0
    this.special = 0
    this.wireSize = 0
    return this
  }

  /**
   * Each name once, spelt as it first appeared
   */
  public names(): string[] {
    const seen = new Map<string, string>()

    for (const header of this.list) {
      if (!seen.has(header.key)) seen.set(header.key, header.name)
    }

    return [...seen.values()]
  }

  /**
   * Every name and value pair, repeats included
   */
  public entries(): HeaderEntry[] {
    return this.list.map((header: StoredHeader): HeaderEntry => [
      header.name,
      header.value,
    ])
  }

  /**
   * Every header as wire lines
   */
  public serialize(): string {
    let text = ''

    for (const header of this.list) {
      text += `${header.name}: ${header.value}\r\n`
    }

    return text
  }

  /**
   * Wire byte length if every header is plain ASCII, or -1
   */
  public measureWire(): number {
    return this.wireSize
  }

  /**
   * Writes every header directly into an ASCII wire buffer
   * @param target buffer receiving the bytes
   * @param offset where to start
   */
  public writeWire(target: Uint8Array, offset: number): number {
    let cursor = offset

    for (const header of this.list) {
      const name = header.name
      for (let char = 0; char < name.length; char++) {
        target[cursor++] = name.charCodeAt(char)
      }

      target[cursor++] = 0x3a
      target[cursor++] = 0x20

      const value = header.value
      for (let char = 0; char < value.length; char++) {
        target[cursor++] = value.charCodeAt(char)
      }

      target[cursor++] = 0x0d
      target[cursor++] = 0x0a
    }

    return cursor
  }

  /**
   * A separate copy that can be changed freely
   */
  public copy(): HttpHeaders {
    const clone = new HttpHeaders()
    const target = clone.list
    for (const entry of this.list) target.push(entry)

    clone.special = this.special
    clone.wireSize = this.wireSize
    return clone
  }

  /**
   * Lets you loop over the headers with for of
   */
  public [Symbol.iterator](): Iterator<HeaderEntry> {
    return this.entries()[Symbol.iterator]()
  }

  /**
   * Stores a validated header and updates tracked metadata
   * @param key lowercase header name
   * @param name original header spelling
   * @param value header value
   * @param ascii true if every character of value is 7-bit ASCII
   */
  private pushChecked(
    key: string,
    name: string,
    value: string,
    ascii: boolean,
  ): void {
    this.list.push({ key, name, value })
    this.special |= HttpHeaders.bitOf(key)
    if (this.wireSize >= 0) {
      this.wireSize = ascii
        ? this.wireSize + name.length + value.length + 4
        : -1
    }
  }

  /**
   * Recomputes cached ASCII wire byte length after a replacement or removal
   */
  private recomputeWire(): void {
    let total = 0
    for (const header of this.list) {
      const value = header.value
      for (let index = 0; index < value.length; index++) {
        if (value.charCodeAt(index) > 0x7f) {
          this.wireSize = -1
          return
        }
      }

      total += header.name.length + value.length + 4
    }

    this.wireSize = total
  }

  /**
   * Validates a header name and returns its lowercase key
   * @param name raw header name
   */
  private static resolveName(name: string): string {
    const known = HttpHeaders.knownNames.get(name)
    if (known !== undefined) return known
    if (!HttpHeaders.isValidName(name)) {
      throw new TypeError('Header name is invalid')
    }

    return name.toLowerCase()
  }

  /**
   * Checks a value for control characters and notes whether it is pure ASCII
   * @param value header value
   */
  private static classifyValue(value: string): 0 | 1 | 2 {
    let ascii = true
    for (let index = 0; index < value.length; index++) {
      const code = value.charCodeAt(index)
      if ((code < 0x20 && code !== 0x09) || code === 0x7f) return 0
      if (code > 0x7f) ascii = false
    }

    return ascii ? 1 : 2
  }

  /**
   * Special header bit for a lowercase key, or 0
   * @param key lowercase header name
   */
  private static bitOf(key: string): number {
    switch (key) {
      case 'content-length':
        return HttpHeaders.bitContentLength
      case 'transfer-encoding':
        return HttpHeaders.bitTransferEncoding
      case 'expect':
        return HttpHeaders.bitExpect
      case 'connection':
        return HttpHeaders.bitConnection
      default:
        return 0
    }
  }
}
