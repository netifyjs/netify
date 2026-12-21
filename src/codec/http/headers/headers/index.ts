import { HeaderSyntax } from '../syntax/index.ts'
import { HeaderWire } from '../wire/index.ts'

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
  public static readonly tokenTable: Uint8Array = HeaderSyntax.shared.tokenTable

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
    return HeaderSyntax.shared.isValidName(name)
  }

  /**
   * True unless the value has a control character other than a tab
   * @param value value to check
   */
  public static isValidValue(value: string): boolean {
    return HeaderSyntax.shared.isValidValue(value)
  }

  /**
   * Trims spaces and tabs
   * @param text a raw value or list member
   */
  public static trim(text: string): string {
    return HeaderSyntax.shared.trim(text)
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
    return (this.special & HeaderSyntax.bitContentLength) !== 0
  }

  /**
   * True if Transfer-Encoding is present
   */
  public get hasTransferEncoding(): boolean {
    return (this.special & HeaderSyntax.bitTransferEncoding) !== 0
  }

  /**
   * True if Expect is present
   */
  public get hasExpect(): boolean {
    return (this.special & HeaderSyntax.bitExpect) !== 0
  }

  /**
   * True if Connection is present
   */
  public get hasConnection(): boolean {
    return (this.special & HeaderSyntax.bitConnection) !== 0
  }

  /**
   * First value for this name, or null
   * @param name any case works
   */
  public get(name: string): string | null {
    const keys = this.keys
    const length = keys.length
    if (length === 0) return null

    const syntax = HeaderSyntax.shared
    const key = syntax.normalizeName(name)
    const bit = syntax.bitOf(key)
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

    const syntax = HeaderSyntax.shared
    const key = syntax.normalizeName(name)
    const bit = syntax.bitOf(key)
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

    const syntax = HeaderSyntax.shared
    const key = syntax.normalizeName(name)
    const bit = syntax.bitOf(key)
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
    return HeaderSyntax.shared.hasToken(
      this.keys,
      this.values,
      this.special,
      name,
      token,
    )
  }

  /**
   * Splits every value on commas and lowercases the pieces
   * @param name header to split
   */
  public tokens(name: string): string[] {
    return HeaderSyntax.shared.splitTokens(this.getAll(name))
  }

  /**
   * Adds a value after checking it, keeping any existing ones
   * @param name header name
   * @param value string or number
   */
  public add(name: string, value: HeaderValue): this {
    const syntax = HeaderSyntax.shared
    const text = typeof value === 'string' ? value : String(value)
    const key = syntax.resolveName(name)
    const kind = syntax.classifyValue(text)
    if (kind === 0) throw new TypeError('Header value is invalid')

    this.pushChecked(key, name, text, kind === 1, syntax.bitOf(key))
    return this
  }

  /**
   * Adds a header after checking it
   * @param name header name
   * @param value header value
   */
  public append(name: string, value: string): this {
    const syntax = HeaderSyntax.shared
    const key = syntax.resolveName(name)
    const kind = syntax.classifyValue(value)
    if (kind === 0) throw new TypeError('Header value is invalid')

    this.pushChecked(key, name, value, kind === 1, syntax.bitOf(key))
    return this
  }

  /**
   * Adds a header whose name and value bytes were already checked by the decoder
   * @param key lowercase header name
   * @param name original header spelling
   * @param value trimmed header value
   * @param ascii true if every byte of value is 7-bit ASCII
   * @param bit optional precomputed special header bit
   */
  public appendParsed(
    key: string,
    name: string,
    value: string,
    ascii: boolean,
    bit?: number,
  ): void {
    const resolvedBit =
      bit !== undefined && bit >= 0 ? bit : HeaderSyntax.shared.bitOf(key)
    this.pushChecked(key, name, value, ascii, resolvedBit)
  }

  /**
   * Drops existing values for the name and adds the new ones
   * @param name header name
   * @param value one value or a list of them
   */
  public set(name: string, value: HeaderValue | readonly HeaderValue[]): this {
    if (typeof value !== 'object') {
      const syntax = HeaderSyntax.shared
      const text = typeof value === 'string' ? value : String(value)
      const key = syntax.resolveName(name)
      const kind = syntax.classifyValue(text)
      if (kind === 0) throw new TypeError('Header value is invalid')

      const bit = syntax.bitOf(key)
      const keys = this.keys
      if (keys.length === 0) {
        this.pushChecked(key, name, text, kind === 1, bit)
        return this
      }

      const headerNames = this.headerNames
      const values = this.values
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
            this.wireSize = HeaderWire.shared.measure(
              this.headerNames,
              this.values,
            )
          }

          return this
        }
      }

      this.pushChecked(key, name, text, kind === 1, bit)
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
    const syntax = HeaderSyntax.shared
    const key = syntax.normalizeName(name)
    const bit = syntax.bitOf(key)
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
      this.wireSize = HeaderWire.shared.measure(this.headerNames, this.values)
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
    return HeaderWire.shared.serialize(this.headerNames, this.values)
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
    return HeaderWire.shared.write(
      this.headerNames,
      this.values,
      target,
      offset,
    )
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
   * Stores a checked header and updates tracked metadata
   * @param key lowercase header name
   * @param name original header spelling
   * @param value header value
   * @param ascii true if every character of value is 7-bit ASCII
   * @param bit precomputed special header bit
   */
  private pushChecked(
    key: string,
    name: string,
    value: string,
    ascii: boolean,
    bit: number,
  ): void {
    this.keys.push(key)
    this.headerNames.push(name)
    this.values.push(value)
    this.special |= bit
    if (this.wireSize >= 0) {
      this.wireSize = ascii
        ? this.wireSize + name.length + value.length + 4
        : -1
    }
  }
}
