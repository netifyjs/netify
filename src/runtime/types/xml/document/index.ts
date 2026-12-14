import type { RuntimeXmlValue } from '../value/index.ts'

/**
 * Parsed XML document keyed by its root tag name
 */
export type RuntimeXmlDocument = Readonly<Record<string, RuntimeXmlValue>>
