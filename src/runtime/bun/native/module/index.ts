import type { RuntimeXmlDocument } from '../../../types/xml/document/index.ts'

/**
 * Shape of the lazily loaded bun XML helper
 */
export type BunModule = {
  /**
   * Native XML parser namespace
   */
  readonly XML: {
    /**
     * Parses XML text into an object tree
     * @param text raw XML string
     */
    parse(text: string): RuntimeXmlDocument
  }
}
