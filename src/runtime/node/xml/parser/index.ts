import { createRequire } from 'node:module'

import type {
  RuntimeXmlDocument,
  RuntimeXmlValue,
} from '../../../types/index.ts'
import { XmlSafety } from '../../../xml/index.ts'
import type { EksmlNode } from '../node/index.ts'

/**
 * Shape of the @eksml/xml parser module
 */
export type EksmlParserModule = {
  /**
   * Parses XML into a tree of element and text nodes
   */
  readonly parse: (
    text: string,
    options?: Readonly<Record<string, unknown>>,
  ) => readonly (EksmlNode | string)[]
}

/**
 * Mutable element counter for one XML parse pass
 */
export type XmlParseState = {
  /**
   * Converted element nodes so far
   */
  nodes: number
}

/**
 * Parses XML documents on Node with @eksml/xml
 * @class
 */
export class NodeXmlParser {
  /**
   * Lazily loaded @eksml/xml parse function, or null
   */
  private xmlParse: EksmlParserModule['parse'] | null

  /**
   * Sets up a Node XML parser
   */
  public constructor() {
    this.xmlParse = null
  }

  /**
   * Parses XML with @eksml/xml
   * @param text raw XML string
   */
  public parse(text: string): RuntimeXmlDocument {
    XmlSafety.shared.scan(text)

    const parse = this.loadParser()
    let nodes: readonly (EksmlNode | string)[]
    try {
      nodes = parse(text, {
        /**
         * Require well-formed XML
         */
        strict: true,
        /**
         * Decode standard XML entities
         */
        entities: true,
      })
    } catch (cause) {
      throw new Error('Invalid XML', { cause })
    }

    const state: XmlParseState = { nodes: 0 }
    const document: Record<string, RuntimeXmlValue> = Object.create(
      null,
    ) as Record<string, RuntimeXmlValue>
    for (const node of nodes) {
      if (typeof node === 'string') {
        if (node.trim().length > 0) throw new Error('XML text outside root')
        continue
      }

      NodeXmlParser.appendNode(document, node, 1, state)
    }

    return document
  }

  /**
   * Loads and caches @eksml/xml on first use
   */
  private loadParser(): EksmlParserModule['parse'] {
    if (this.xmlParse !== null) return this.xmlParse

    const requireFromModule = createRequire(import.meta.url)
    let loaded: EksmlParserModule
    try {
      loaded = requireFromModule('@eksml/xml/parser') as EksmlParserModule
    } catch {
      try {
        loaded = requireFromModule('@eksml/xml') as EksmlParserModule
      } catch (cause) {
        throw new Error('Install @eksml/xml for XML on Node', { cause })
      }
    }

    if (typeof loaded.parse !== 'function') {
      throw new Error('Install @eksml/xml for XML on Node')
    }

    this.xmlParse = loaded.parse
    return this.xmlParse
  }

  /**
   * Converts an @eksml/xml element into the plain object format
   * @param node element node to convert
   * @param depth current nesting level
   * @param state node count tracker
   */
  private static convertNode(
    node: EksmlNode,
    depth: number,
    state: XmlParseState,
  ): RuntimeXmlValue {
    if (depth > XmlSafety.maxDepth) throw new Error('XML is too deep')

    const element: Record<string, RuntimeXmlValue> = Object.create(
      null,
    ) as Record<string, RuntimeXmlValue>
    let hasAttributes = false
    if (node.attributes !== null) {
      for (const [key, value] of Object.entries(node.attributes)) {
        if (XmlSafety.shared.isForbiddenKey(key)) {
          throw new Error('XML attribute is not allowed')
        }

        element[`@${key}`] = value
        hasAttributes = true
      }
    }

    let hasChildren = false
    let text = ''
    for (const child of node.children) {
      if (typeof child === 'string') {
        text += child
        continue
      }

      hasChildren = true
      NodeXmlParser.appendNode(element, child, depth + 1, state)
    }

    if (!hasAttributes && !hasChildren) return text
    if (text.length > 0 && (!hasChildren || text.trim().length > 0)) {
      element['#text'] = text
    }

    return element
  }

  /**
   * Adds one child element onto a parent object
   * @param parent target object
   * @param node child element
   * @param depth current nesting level
   * @param state node count tracker
   */
  private static appendNode(
    parent: Record<string, RuntimeXmlValue>,
    node: EksmlNode,
    depth: number,
    state: XmlParseState,
  ): void {
    state.nodes += 1
    if (state.nodes > XmlSafety.maxNodes) {
      throw new Error('XML has too many nodes')
    }

    const tag = node.tagName
    if (XmlSafety.shared.isForbiddenKey(tag)) {
      throw new Error('XML tag is not allowed')
    }

    const value = NodeXmlParser.convertNode(node, depth, state)
    const existing = parent[tag]
    if (existing === undefined) {
      parent[tag] = value
      return
    }

    if (Array.isArray(existing)) {
      existing.push(value)
      return
    }

    parent[tag] = [existing, value]
  }
}
