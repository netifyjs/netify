import type {
  RuntimeListener,
  RuntimeTlsOptions,
} from '../../../runtime/types/index.ts'

/**
 * Holds the active socket listener and swaps it on TLS reload
 * @class
 */
export class ListenerSlot {
  /**
   * Active listening socket
   */
  private listener: RuntimeListener

  /**
   * Active TLS settings kept for rollback on failure
   */
  private currentTls: RuntimeTlsOptions

  /**
   * Whether two listeners can bind the port together
   */
  private readonly reusePort: boolean

  /**
   * Opens a replacement listener with updated TLS settings
   */
  private readonly open: (
    tls: RuntimeTlsOptions,
  ) => RuntimeListener | Promise<RuntimeListener>

  /**
   * Whether the listener stopped accepting
   */
  private stopped: boolean

  /**
   * Wraps the initial TLS listener
   * @param listener initial listening socket
   * @param tls active TLS settings
   * @param reusePort whether the port allows simultaneous binds
   * @param open builds a replacement listener
   */
  public constructor(
    listener: RuntimeListener,
    tls: RuntimeTlsOptions,
    reusePort: boolean,
    open: (
      tls: RuntimeTlsOptions,
    ) => RuntimeListener | Promise<RuntimeListener>,
  ) {
    this.listener = listener
    this.currentTls = tls
    this.reusePort = reusePort
    this.open = open
    this.stopped = false
  }

  /**
   * Stops accepting new connections on the active listener
   */
  public stop(): void | Promise<void> {
    this.stopped = true
    return this.listener.stop(false)
  }

  /**
   * Cuts off whoever is still connected
   */
  public cut(): void | Promise<void> {
    return this.listener.stop(true)
  }

  /**
   * Replaces the listening socket with updated TLS settings
   * @param tls replacement certificates and TLS settings
   */
  public async reloadTls(tls: RuntimeTlsOptions): Promise<void> {
    if (this.stopped) throw new Error('Server is closed')

    if (this.listener.reloadTls !== undefined) {
      try {
        await this.listener.reloadTls(tls)
        this.currentTls = tls
      } catch (cause) {
        throw new Error('TLS reload failed', { cause })
      }

      return
    }

    if (this.reusePort) {
      let next: RuntimeListener
      try {
        next = await this.open(tls)
      } catch (cause) {
        throw new Error('TLS reload failed', { cause })
      }

      const previous = this.listener
      this.listener = next
      this.currentTls = tls
      void previous.stop(false)
      return
    }

    const previousTls = this.currentTls
    void this.listener.stop(false)

    try {
      this.listener = await this.open(tls)
      this.currentTls = tls
    } catch (cause) {
      try {
        this.listener = await this.open(previousTls)
      } catch (rollbackCause) {
        throw new Error('TLS reload rollback failed', {
          cause: rollbackCause,
        })
      }

      throw new Error('TLS reload failed', { cause })
    }
  }
}
