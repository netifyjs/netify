/**
 * Size limits for HttpObjectDecoder
 */
export type HttpDecoderOptions = {
  /**
   * Longest first line in bytes, 4096 by default
   */
  readonly maxInitialLineLength?: number

  /**
   * Header block cap in bytes, 8192 by default
   */
  readonly maxHeaderSize?: number

  /**
   * Biggest chunk piece passed on
   */
  readonly maxChunkSize?: number

  /**
   * Ms a head gets to arrive in full, off by default
   */
  readonly headerTimeout?: number

  /**
   * Maximum header lines per message, 100 by default
   */
  readonly maxHeaderCount?: number

  /**
   * Maximum trailer lines per chunked message, 32 by default
   */
  readonly maxTrailerCount?: number
}
