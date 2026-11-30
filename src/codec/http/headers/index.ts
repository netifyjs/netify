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
   * RFC 9110 token characters
   */
  private static readonly token: RegExp = /^[!#$%&'*+.^_`|~0-9A-Za-z-]+$/

  /**
   * CR, LF and NUL, which would let someone inject headers
   */
  private static readonly forbidden: RegExp = /[\r\n\0]/

  /**
   * Every header in the order it was added
   */
  private readonly list: StoredHeader[]

  /**
   * Starts with the given entries, checking each one
   * @param entries headers to start with
   */
  public constructor(entries: Iterable<HeaderEntry> = []) {
    this.list = []

    for (const [name, value] of entries) this.add(name, value)
  }

  /**
   * True if the name is a valid HTTP token
   * @param name name to check
   */
  public static isValidName(name: string): boolean {
    return HttpHeaders.token.test(name)
  }

  /**
   * True unless the value has CR, LF or NUL in it
   * @param value value to check
   */
  public static isValidValue(value: string): boolean {
    return !HttpHeaders.forbidden.test(value)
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
   * First value for this name, or null
   * @param name any case works
   */
  public get(name: string): string | null {
    const key = name.toLowerCase()

    for (const header of this.list) {
      if (header.key === key) return header.value
    }

    return null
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
    const key = name.toLowerCase()
    const wanted = token.toLowerCase()

    for (const header of this.list) {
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
    const text = String(value)
    const reason = HttpHeaders.refusal(name, text)
    if (reason !== null) throw new TypeError(reason)

    this.list.push({ key: name.toLowerCase(), name, value: text })
    return this
  }

  /**
   * Skips validation, for the decoder which has checked already
   * @param name header name
   * @param value header value
   */
  public append(name: string, value: string): this {
    this.list.push({ key: name.toLowerCase(), name, value })
    return this
  }

  /**
   * Drops existing values for the name and adds the new ones
   * @param name header name
   * @param value one value or a list of them
   */
  public set(name: string, value: HeaderValue | readonly HeaderValue[]): this {
    const values: readonly HeaderValue[] =
      typeof value === 'object' ? value : [value]

    this.remove(name)
    for (const item of values) this.add(name, item)
    return this
  }

  /**
   * Drops every entry with this name
   * @param name any case works
   */
  public remove(name: string): this {
    const key = name.toLowerCase()

    for (let index = this.list.length - 1; index >= 0; index--) {
      if (this.list[index]?.key === key) this.list.splice(index, 1)
    }

    return this
  }

  /**
   * Empties the lot
   */
  public clear(): this {
    this.list.length = 0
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
   * A separate copy that can be changed freely
   */
  public copy(): HttpHeaders {
    return new HttpHeaders(this.entries())
  }

  /**
   * Lets you loop over the headers with for of
   */
  public [Symbol.iterator](): Iterator<HeaderEntry> {
    return this.entries()[Symbol.iterator]()
  }

  /**
   * Reports a bad name or value
   * @param name name to check
   * @param value value to check
   */
  private static refusal(name: string, value: string): string | null {
    if (!HttpHeaders.isValidName(name)) return 'Header name is invalid'
    if (!HttpHeaders.isValidValue(value)) return 'Header value is invalid'

    return null
  }
}
