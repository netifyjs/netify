/**
 * Checks, normalises and scans RFC 9110 HTTP header names, values and token lists
 * @class
 */
export class HeaderSyntax {
  /**
   * Shared header syntax helper instance
   */
  public static readonly shared: HeaderSyntax = new HeaderSyntax()

  /**
   * Bit for Content-Length in the special header mask
   */
  public static readonly bitContentLength: number = 1

  /**
   * Bit for Transfer-Encoding in the special header mask
   */
  public static readonly bitTransferEncoding: number = 2

  /**
   * Bit for Expect in the special header mask
   */
  public static readonly bitExpect: number = 4

  /**
   * Bit for Connection in the special header mask
   */
  public static readonly bitConnection: number = 8

  /**
   * Bit for Content-Encoding in the special header mask
   */
  public static readonly bitContentEncoding: number = 16

  /**
   * Bit for Content-Range in the special header mask
   */
  public static readonly bitContentRange: number = 32

  /**
   * Bit for Cache-Control in the special header mask
   */
  public static readonly bitCacheControl: number = 64

  /**
   * Bit for Content-Type in the special header mask
   */
  public static readonly bitContentType: number = 128

  /**
   * Bit for Vary in the special header mask
   */
  public static readonly bitVary: number = 256

  /**
   * Bit for ETag in the special header mask
   */
  public static readonly bitEtag: number = 512

  /**
   * Lookup table for RFC 9110 token characters
   */
  public readonly tokenTable: Uint8Array

  /**
   * Pre-validated lowercase keys for common header spellings
   */
  private readonly knownNames: ReadonlyMap<string, string>

  /**
   * Builds the RFC 9110 token lookup table and known header map
   */
  public constructor() {
    const table = new Uint8Array(128)
    const allowed =
      "!#$%&'*+-.^_`|~0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
    for (let index = 0; index < allowed.length; index++) {
      table[allowed.charCodeAt(index)] = 1
    }

    this.tokenTable = table
    this.knownNames = new Map<string, string>([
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
  }

  /**
   * True if the name is a valid HTTP token
   * @param name name to check
   */
  public isValidName(name: string): boolean {
    const length = name.length
    if (length === 0) return false

    const table = this.tokenTable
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
  public isValidValue(value: string): boolean {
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
  public trim(text: string): string {
    let start = 0
    let end = text.length

    while (start < end && this.isBlank(text.charCodeAt(start))) {
      start += 1
    }

    while (end > start && this.isBlank(text.charCodeAt(end - 1))) {
      end -= 1
    }

    return start === 0 && end === text.length ? text : text.slice(start, end)
  }

  /**
   * Lowercase lookup key for a header name
   * @param name raw header name
   */
  public normalizeName(name: string): string {
    return this.knownNames.get(name) ?? name.toLowerCase()
  }

  /**
   * Checks a header name and returns its lowercase key
   * @param name raw header name
   */
  public resolveName(name: string): string {
    const known = this.knownNames.get(name)
    if (known !== undefined) return known
    if (!this.isValidName(name)) {
      throw new TypeError('Header name is invalid')
    }

    return name.toLowerCase()
  }

  /**
   * Checks a value for control characters and notes whether it is pure ASCII
   * @param value header value
   */
  public classifyValue(value: string): 0 | 1 | 2 {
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
  public bitOf(key: string): number {
    switch (key) {
      case 'content-length':
        return HeaderSyntax.bitContentLength
      case 'transfer-encoding':
        return HeaderSyntax.bitTransferEncoding
      case 'expect':
        return HeaderSyntax.bitExpect
      case 'connection':
        return HeaderSyntax.bitConnection
      case 'content-encoding':
        return HeaderSyntax.bitContentEncoding
      case 'content-range':
        return HeaderSyntax.bitContentRange
      case 'cache-control':
        return HeaderSyntax.bitCacheControl
      case 'content-type':
        return HeaderSyntax.bitContentType
      case 'vary':
        return HeaderSyntax.bitVary
      case 'etag':
        return HeaderSyntax.bitEtag
      default:
        return 0
    }
  }

  /**
   * Checks whether any entry for name contains token in a comma separated list
   * @param keys lowercased header names
   * @param values header values aligned with keys
   * @param special presence bitmask for tracked headers
   * @param name header name to search
   * @param token target token to match
   */
  public hasToken(
    keys: readonly string[],
    values: readonly string[],
    special: number,
    name: string,
    token: string,
  ): boolean {
    const length = keys.length
    if (length === 0) return false

    const key = this.normalizeName(name)
    const bit = this.bitOf(key)
    if (bit !== 0 && (special & bit) === 0) return false

    const tokenLength = token.length
    for (let index = 0; index < length; index++) {
      if (keys[index] !== key) continue

      const value = values[index] ?? ''
      if (value.length === tokenLength) {
        if (this.equalsIgnoreCase(value, 0, tokenLength, token)) return true
        continue
      }

      if (this.listHas(value, token)) return true
    }

    return false
  }

  /**
   * Splits header values on commas, trimming blanks and lowercasing each token
   * @param values header values for one name
   */
  public splitTokens(values: readonly string[]): string[] {
    const tokens: string[] = []

    for (const value of values) {
      for (const part of value.split(',')) {
        const token = this.trim(part).toLowerCase()
        if (token !== '') tokens.push(token)
      }
    }

    return tokens
  }

  /**
   * Whether a comma separated value holds a token, ignoring case and spaces
   * @param value the header value
   * @param token target token to match
   */
  public listHas(value: string, token: string): boolean {
    const total = value.length
    let start = 0

    while (start <= total) {
      let end = value.indexOf(',', start)
      if (end === -1) end = total

      let tokenStart = start
      let tokenEnd = end
      while (
        tokenStart < tokenEnd &&
        this.isBlank(value.charCodeAt(tokenStart))
      ) {
        tokenStart += 1
      }

      while (
        tokenEnd > tokenStart &&
        this.isBlank(value.charCodeAt(tokenEnd - 1))
      ) {
        tokenEnd -= 1
      }

      if (this.equalsIgnoreCase(value, tokenStart, tokenEnd, token)) {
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
  public equalsIgnoreCase(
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
   * Space or tab
   * @param code character to check
   */
  private isBlank(code: number): boolean {
    return code === 0x20 || code === 0x09
  }
}
