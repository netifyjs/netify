import type { RuntimeXmlDocument } from '../../types/xml/document/index.ts'
import type { RuntimeXmlValue } from '../../types/xml/value/index.ts'

/**
 * Guards XML parsing against declarations, excessive depth and prototype pollution
 * @class
 */
export class XmlSafety {
  /**
   * Shared XML safety guard instance
   */
  public static readonly shared: XmlSafety = new XmlSafety()

  /**
   * Maximum element nesting depth
   */
  public static readonly maxDepth: number = 256

  /**
   * Maximum element opening tags allowed per document
   */
  public static readonly maxNodes: number = 100_000

  /**
   * Disallowed element and attribute names
   */
  private readonly forbiddenKeys: ReadonlySet<string>

  /**
   * Builds the forbidden key set
   */
  private constructor() {
    this.forbiddenKeys = new Set<string>([
      '__proto__',
      'constructor',
      'prototype',
    ])
  }

  /**
   * Whether a tag or attribute name is forbidden
   * @param key name to check
   */
  public isForbiddenKey(key: string): boolean {
    return this.forbiddenKeys.has(key)
  }

  /**
   * Scans raw XML in one pass for forbidden declarations, tags, depth and node caps
   * @param text raw XML string
   */
  public scan(text: string): void {
    const length = text.length
    let cursor = 0
    let depth = 0
    let nodes = 0

    while (cursor < length) {
      const open = text.indexOf('<', cursor)
      if (open === -1) return

      const next = open + 1
      if (next >= length) throw new Error('Invalid XML')

      const code = text.charCodeAt(next)
      if (code === 0x21) {
        if (text.startsWith('<!--', open)) {
          const end = text.indexOf('-->', open + 4)
          if (end === -1) throw new Error('Invalid XML')

          cursor = end + 3
          continue
        }

        if (text.startsWith('<![CDATA[', open)) {
          const end = text.indexOf(']]>', open + 9)
          if (end === -1) throw new Error('Invalid XML')

          cursor = end + 3
          continue
        }

        if (this.isForbiddenDeclaration(text, open + 2)) {
          throw new Error('XML declarations are not allowed')
        }

        cursor = open + 2
        continue
      }

      if (code === 0x3f) {
        const end = text.indexOf('?>', open + 2)
        if (end === -1) throw new Error('Invalid XML')

        cursor = end + 2
        continue
      }

      if (code === 0x2f) {
        const end = text.indexOf('>', open + 2)
        if (end === -1) throw new Error('Invalid XML')

        if (depth > 0) depth -= 1
        cursor = end + 1
        continue
      }

      const close = this.findTagEnd(text, next, length)
      if (close === -1) throw new Error('Invalid XML')

      this.checkTagName(text, next, close)

      nodes += 1
      if (nodes > XmlSafety.maxNodes) throw new Error('XML has too many nodes')

      const selfClosing = close > next && text.charCodeAt(close - 1) === 0x2f
      const nextDepth = depth + 1
      if (nextDepth > XmlSafety.maxDepth) throw new Error('XML is too deep')

      if (!selfClosing) depth = nextDepth
      cursor = close + 1
    }
  }

  /**
   * Copies a parsed XML document into null-prototype objects without forbidden keys
   * @param document parsed XML document
   */
  public sanitise(document: unknown): RuntimeXmlDocument {
    if (
      typeof document !== 'object' ||
      document === null ||
      Array.isArray(document)
    ) {
      throw new Error('Invalid XML')
    }

    return this.sanitiseObject(document as Readonly<Record<string, unknown>>, 0)
  }

  /**
   * Recursively sanitises a parsed XML value into null-prototype structures
   * @param value parsed node, array or scalar
   * @param depth current nesting level
   */
  private sanitiseValue(value: unknown, depth: number): RuntimeXmlValue {
    if (typeof value !== 'object' || value === null) {
      return value as RuntimeXmlValue
    }

    if (Array.isArray(value)) {
      const items: RuntimeXmlValue[] = []
      for (const item of value) {
        items.push(this.sanitiseValue(item, depth))
      }

      return items
    }

    if (depth > XmlSafety.maxDepth) throw new Error('XML is too deep')

    return this.sanitiseObject(
      value as Readonly<Record<string, unknown>>,
      depth,
    )
  }

  /**
   * Copies own enumerable properties onto a null-prototype object after key checks
   * @param source raw parsed object
   * @param depth current nesting level
   */
  private sanitiseObject(
    source: Readonly<Record<string, unknown>>,
    depth: number,
  ): RuntimeXmlDocument {
    const prototype: unknown = Object.getPrototypeOf(source)
    if (prototype !== null && prototype !== Object.prototype) {
      throw new Error('XML tag is not allowed')
    }

    const target: Record<string, RuntimeXmlValue> = Object.create(
      null,
    ) as Record<string, RuntimeXmlValue>
    for (const key of Object.keys(source)) {
      if (this.isForbiddenKey(key)) {
        throw new Error('XML tag is not allowed')
      }

      if (key.startsWith('@') && this.isForbiddenKey(key.slice(1))) {
        throw new Error('XML attribute is not allowed')
      }

      target[key] = this.sanitiseValue(source[key], depth + 1)
    }

    return target
  }

  /**
   * Rejects opening tags with forbidden property names
   * @param text raw XML string
   * @param start index of the tag's first character
   * @param close index of the closing angle bracket
   */
  private checkTagName(text: string, start: number, close: number): void {
    let end = start
    while (end < close) {
      const code = text.charCodeAt(end)
      if (
        code === 0x20 ||
        code === 0x09 ||
        code === 0x0a ||
        code === 0x0d ||
        code === 0x2f
      ) {
        break
      }

      end += 1
    }

    const size = end - start
    if (
      (size === 9 || size === 11) &&
      this.isForbiddenKey(text.slice(start, end))
    ) {
      throw new Error('XML tag is not allowed')
    }
  }

  /**
   * Finds the closing angle bracket of an opening tag outside quoted attributes
   * @param text raw XML string
   * @param start first character after the opening angle bracket
   * @param length total string length
   */
  private findTagEnd(text: string, start: number, length: number): number {
    let quote = 0
    for (let index = start; index < length; index++) {
      const code = text.charCodeAt(index)
      if (quote !== 0) {
        if (code === quote) quote = 0
      } else if (code === 0x22 || code === 0x27) {
        quote = code
      } else if (code === 0x3e) {
        return index
      }
    }

    return -1
  }

  /**
   * Whether a bang construct introduces a forbidden DOCTYPE or ENTITY declaration
   * @param text raw XML string
   * @param start first index after <!
   */
  private isForbiddenDeclaration(text: string, start: number): boolean {
    let index = start
    while (index < text.length) {
      const code = text.charCodeAt(index)
      if (code !== 0x20 && code !== 0x09 && code !== 0x0a && code !== 0x0d) {
        break
      }

      index += 1
    }

    return (
      this.matchesWord(text, index, 'DOCTYPE') ||
      this.matchesWord(text, index, 'ENTITY')
    )
  }

  /**
   * Case-insensitive ASCII word check at start with a word boundary
   * @param text raw XML string
   * @param start position to compare
   * @param word uppercase ASCII keyword
   */
  private matchesWord(text: string, start: number, word: string): boolean {
    const end = start + word.length
    if (end > text.length) return false

    for (let offset = 0; offset < word.length; offset++) {
      const code = text.charCodeAt(start + offset)
      const upper = code >= 0x61 && code <= 0x7a ? code - 0x20 : code
      if (upper !== word.charCodeAt(offset)) return false
    }

    if (end === text.length) return true

    const after = text.charCodeAt(end)
    return !(
      (after >= 0x30 && after <= 0x39) ||
      (after >= 0x41 && after <= 0x5a) ||
      (after >= 0x61 && after <= 0x7a) ||
      after === 0x5f
    )
  }
}
