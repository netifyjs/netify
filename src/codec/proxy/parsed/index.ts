import type { ProxyAddress } from '../address/index.ts'

/**
 * Parsed PROXY header and its byte length
 */
export type ParsedProxyHeader = {
  /**
   * Extracted addresses
   */
  readonly address: ProxyAddress

  /**
   * Bytes consumed by the header
   */
  readonly length: number
}
