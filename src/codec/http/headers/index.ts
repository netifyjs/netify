/**
 * One header as a name and value pair
 */
export type HeaderEntry = readonly [name: string, value: string]

/**
 * Numbers are fine too, they get turned into strings
 */
export type HeaderValue = string | number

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
    ['Content-Encoding', 'content-encoding'],
    ['content-encoding', 'content-encoding'],
    ['Content-Range', 'content-range'],
    ['content-range', 'content-range'],
    ['Vary', 'vary'],
    ['vary', 'vary'],
    ['ETag', 'etag'],
    ['etag', 'etag'],
    ['Cookie', 'cookie'],
    ['cookie', 'cookie'],
    ['Set-Cookie', 'set-cookie'],
    ['set-cookie', 'set-cookie'],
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
   * Bit for Content-Encoding in the special header mask
   */
  private static readonly bitContentEncoding: number = 16

  /**
   * Bit for Content-Range in the special header mask
   */
  private static readonly bitContentRange: number = 32

  /**
   * Bit for Cache-Control in the special header mask
   */
  private static readonly bitCacheControl: number = 64

  /**
   * Bit for Content-Type in the special header mask
   */
  private static readonly bitContentType: number = 128

  /**
   * Bit for Vary in the special header mask
   */
  private static readonly bitVary: number = 256

  /**
   * Bit for ETag in the special header mask
   */
  private static readonly bitEtag: number = 512

  /**
   * Lowercased header names in insertion order
   */
  private readonly keys: string[]

  /**
   * Original header spellings lined up with keys
   */
  private readonly headerNames: string[]

  /**
   * Header values lined up with keys
   */
  private readonly values: string[]

  /**
   * Bitmask tracking presence of common lookup headers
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
    this.keys = []
    this.headerNames = []
    this.values = []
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
    return this.keys.length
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
    const keys = this.keys
    const length = keys.length
    if (length === 0) return null

    const key = HttpHeaders.knownNames.get(name) ?? name.toLowerCase()
    const bit = HttpHeaders.bitOf(key)
    if (bit !== 0 && (this.special & bit) === 0) return null

    const values = this.values
    for (let index = 0; index < length; index++) {
      if (keys[index] === key) return values[index] ?? null
    }

    return null
  }

  /**
   * Single value for this name, null if absent, or undefined if repeated
   * @param name any case works
   */
  public getOnly(name: string): string | null | undefined {
    const keys = this.keys
    const length = keys.length
    if (length === 0) return null

    const key = HttpHeaders.knownNames.get(name) ?? name.toLowerCase()
    const bit = HttpHeaders.bitOf(key)
    if (bit !== 0 && (this.special & bit) === 0) return null

    const values = this.values
    let found: string | null = null
    for (let index = 0; index < length; index++) {
      if (keys[index] !== key) continue
      if (found !== null) return undefined

      found = values[index] ?? ''
    }

    return found
  }

  /**
   * All values for this name, in order
   * @param name any case works
   */
  public getAll(name: string): string[] {
    const keys = this.keys
    const length = keys.length
    if (length === 0) return []

    const key = HttpHeaders.knownNames.get(name) ?? name.toLowerCase()
    const bit = HttpHeaders.bitOf(key)
    if (bit !== 0 && (this.special & bit) === 0) return []

    const values = this.values
    const matched: string[] = []
    for (let index = 0; index < length; index++) {
      if (keys[index] === key) matched.push(values[index] ?? '')
    }

    return matched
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
    const keys = this.keys
    const length = keys.length
    if (length === 0) return false

    const key = HttpHeaders.knownNames.get(name) ?? name.toLowerCase()
    const bit = HttpHeaders.bitOf(key)
    if (bit !== 0 && (this.special & bit) === 0) return false

    const values = this.values
    const tokenLength = token.length
    for (let index = 0; index < length; index++) {
      if (keys[index] !== key) continue

      const value = values[index] ?? ''
      if (value.length === tokenLength) {
        if (HttpHeaders.equalsIgnoreCase(value, 0, tokenLength, token)) {
          return true
        }

        continue
      }

      if (HttpHeaders.listHas(value, token)) return true
    }

    return false
  }

  /**
   * Whether a comma separated value holds a token, ignoring case and spaces
   * @param value the header value
   * @param token target token to match
   */
  private static listHas(value: string, token: string): boolean {
    const total = value.length
    let start = 0

    while (start <= total) {
      let end = value.indexOf(',', start)
      if (end === -1) end = total

      let tokenStart = start
      let tokenEnd = end
      while (
        tokenStart < tokenEnd &&
        HttpHeaders.isBlank(value.charCodeAt(tokenStart))
      ) {
        tokenStart += 1
      }

      while (
        tokenEnd > tokenStart &&
        HttpHeaders.isBlank(value.charCodeAt(tokenEnd - 1))
      ) {
        tokenEnd -= 1
      }

      if (HttpHeaders.equalsIgnoreCase(value, tokenStart, tokenEnd, token)) {
        return true
      }

      start = end + 1
    }

    return false
  }

  /**
   * Compares a slice of text against a target token ignoring ASCII case
   * @param text full string to read from
   * @param start slice start offset
   * @param end slice end offset
   * @param target token to compare against
   */
  private static equalsIgnoreCase(
    text: string,
    start: number,
    end: number,
    target: string,
  ): boolean {
    const length = target.length
    if (end - start !== length) return false

    for (let index = 0; index < length; index++) {
      let left = text.charCodeAt(start + index)
      let right = target.charCodeAt(index)
      if (left === right) continue
      if (left >= 0x41 && left <= 0x5a) left |= 0x20
      if (right >= 0x41 && right <= 0x5a) right |= 0x20
      if (left !== right) return false
    }

    return true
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

      const keys = this.keys
      const headerNames = this.headerNames
      const values = this.values
      const bit = HttpHeaders.bitOf(key)
      if (bit === 0 || (this.special & bit) !== 0) {
        let replaced = false
        let delta = 0
        for (let index = 0; index < keys.length; index++) {
          if (keys[index] !== key) continue
          const oldName = headerNames[index] ?? ''
          const oldValue = values[index] ?? ''
          if (!replaced) {
            delta =
              name.length + text.length - (oldName.length + oldValue.length)
            headerNames[index] = name
            values[index] = text
            replaced = true
          } else {
            delta -= oldName.length + oldValue.length + 4
            keys.splice(index, 1)
            headerNames.splice(index, 1)
            values.splice(index, 1)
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
    const keys = this.keys
    const headerNames = this.headerNames
    const values = this.values
    for (let index = keys.length - 1; index >= 0; index--) {
      if (keys[index] === key) {
        keys.splice(index, 1)
        headerNames.splice(index, 1)
        values.splice(index, 1)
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
    this.keys.length = 0
    this.headerNames.length = 0
    this.values.length = 0
    this.special = 0
    this.wireSize = 0
    return this
  }

  /**
   * Each name once, spelt as it first appeared
   */
  public names(): string[] {
    const seen = new Map<string, string>()
    const keys = this.keys
    const headerNames = this.headerNames

    for (let index = 0; index < keys.length; index++) {
      const key = keys[index] ?? ''
      if (!seen.has(key)) seen.set(key, headerNames[index] ?? '')
    }

    return [...seen.values()]
  }

  /**
   * Every name and value pair, repeats included
   */
  public entries(): HeaderEntry[] {
    const length = this.keys.length
    const headerNames = this.headerNames
    const values = this.values
    const result = new Array<HeaderEntry>(length)

    for (let index = 0; index < length; index++) {
      result[index] = [headerNames[index] ?? '', values[index] ?? '']
    }

    return result
  }

  /**
   * Every header as wire lines
   */
  public serialize(): string {
    let text = ''
    const length = this.keys.length
    const headerNames = this.headerNames
    const values = this.values

    for (let index = 0; index < length; index++) {
      text += `${headerNames[index] ?? ''}: ${values[index] ?? ''}\r\n`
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
    const length = this.keys.length
    const headerNames = this.headerNames
    const values = this.values

    for (let index = 0; index < length; index++) {
      const name = headerNames[index] ?? ''
      for (let char = 0; char < name.length; char++) {
        target[cursor++] = name.charCodeAt(char)
      }

      target[cursor++] = 0x3a
      target[cursor++] = 0x20

      const value = values[index] ?? ''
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
    const length = this.keys.length
    for (let index = 0; index < length; index++) {
      clone.keys.push(this.keys[index] ?? '')
      clone.headerNames.push(this.headerNames[index] ?? '')
      clone.values.push(this.values[index] ?? '')
    }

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
    this.keys.push(key)
    this.headerNames.push(name)
    this.values.push(value)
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
    const length = this.keys.length
    const headerNames = this.headerNames
    const values = this.values
    for (let index = 0; index < length; index++) {
      const value = values[index] ?? ''
      for (let char = 0; char < value.length; char++) {
        if (value.charCodeAt(char) > 0x7f) {
          this.wireSize = -1
          return
        }
      }

      total += (headerNames[index]?.length ?? 0) + value.length + 4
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
      case 'content-encoding':
        return HttpHeaders.bitContentEncoding
      case 'content-range':
        return HttpHeaders.bitContentRange
      case 'cache-control':
        return HttpHeaders.bitCacheControl
      case 'content-type':
        return HttpHeaders.bitContentType
      case 'vary':
        return HttpHeaders.bitVary
      case 'etag':
        return HttpHeaders.bitEtag
      default:
        return 0
    }
  }
}
