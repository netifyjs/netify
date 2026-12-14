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
