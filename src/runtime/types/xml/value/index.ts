import type { RuntimeXmlElement } from '../element/index.ts'

/**
 * Value stored under an XML element or attribute
 */
export type RuntimeXmlValue =
  string | RuntimeXmlElement | readonly RuntimeXmlValue[]
