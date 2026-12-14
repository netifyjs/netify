/**
 * Who hears about a buffer's state changing
 */
export type OutboundEvents = {
  /**
   * The buffer crossed a water mark
   * @param writable which way it went
   */
  writability(writable: boolean): void

  /**
   * A write was refused or the socket failed
   * @param error what went wrong
   */
  failed(error: Error): void
}
