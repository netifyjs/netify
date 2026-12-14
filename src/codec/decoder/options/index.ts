/**
 * Limits shared by every byte decoder
 */
export type DecoderOptions = {
  /**
   * Most bytes held between reads
   */
  readonly maxCumulation?: number

  /**
   * Hands frames out from a pool and takes them back after channelRead returns, true by default
   */
  readonly pooled?: boolean
}
