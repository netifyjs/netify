import { createRequire } from 'node:module'

import type { RuntimeXmlDocument } from '../../../types/index.ts'
import { XmlSafety } from '../../../xml/index.ts'
import { XmlTree } from '../tree/index.ts'

/**
 * The parts of a saxes parser Netify uses
 */
type SaxesParser = {
  /**
   * Listens for parts of a document
   */
  readonly on: {
    (event: 'error', listener: (error: Error) => void): void
    (event: 'text' | 'cdata', listener: (text: string) => void): void
    (event: 'closetag', listener: () => void): void
    (
      event: 'opentag',
      listener: (tag: {
        readonly name: string
        readonly attributes: Readonly<Record<string, string>>
      }) => void,
    ): void
  }

  /**
   * Feeds it text
   */
  readonly write: (text: string) => void

  /**
   * Ends the document
   */
  readonly close: () => void
}

/**
 * How saxes should read a document
 */
type SaxesOptions = {
  /**
   * Whether it tracks lines and columns
   */
  readonly position: boolean

  /**
   * Version it goes by
   */
  readonly defaultXMLVersion: '1.0'

  /**
   * Whether that version always wins
   */
  readonly forceXMLVersion: true
}

/**
 * Shape of the saxes module
 */
type SaxesModule = {
  /**
   * Makes a parser
   */
  readonly SaxesParser: new (options: SaxesOptions) => SaxesParser
}

/**
 * Parses XML on Node with saxes
 * @class
 */
export class NodeXmlParser {
  /**
   * The saxes module, or null
   */
  private module: SaxesModule | null

  /**
   * Leaves saxes for the first document
   */
  public constructor() {
    this.module = null
  }

  /**
   * Parses one document
   * @param text raw XML string
   */
  public parse(text: string): RuntimeXmlDocument {
    XmlSafety.shared.scan(text)
    if (!text.isWellFormed()) throw new Error('Invalid XML')

    const { SaxesParser: Parser } = this.load()
    const parser = new Parser({
      /**
       * Not worth the time
       */
      position: false,
      /**
       * Same rules as Bun
       */
      defaultXMLVersion: '1.0',
      /**
       * Whatever the document says
       */
      forceXMLVersion: true,
    })

    const tree = new XmlTree()
    parser.on('error', (cause: Error): void => {
      throw new Error('Invalid XML', { cause })
    })
    parser.on('opentag', (tag): void => {
      tree.enter(tag.name, tag.attributes)
    })
    parser.on('text', (part: string): void => {
      tree.write(part)
    })
    parser.on('cdata', (part: string): void => {
      tree.write(part)
    })
    parser.on('closetag', (): void => {
      tree.leave()
    })

    parser.write(text)
    parser.close()
    return tree.document
  }

  /**
   * Loads saxes once
   */
  private load(): SaxesModule {
    if (this.module !== null) return this.module

    try {
      this.module = createRequire(import.meta.url)('saxes') as SaxesModule
    } catch (cause) {
      throw new Error('Install saxes for XML on Node', { cause })
    }

    return this.module
  }
}
