/**
 * Connection that hasn't started TLS yet
 */
export type RuntimeRawConnection = {
  /**
   * Cuts it off
   */
  cut(): void

  /**
   * Hears that it's gone, with or without a handshake
   */
  onClose(listener: () => void): void
}
