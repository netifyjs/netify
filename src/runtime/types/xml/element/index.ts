import type { RuntimeXmlValue } from '../value/index.ts'

/**
 * Parsed XML element
 */
/* eslint-disable-next-line @typescript-eslint/consistent-indexed-object-style */
export type RuntimeXmlElement = {
  /**
   * Attributes, text and child elements
   */
  readonly [key: string]: RuntimeXmlValue
}
