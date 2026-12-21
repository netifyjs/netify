import type { RuntimeTimeout } from '../../../runtime/types/timeout/index.ts'

/**
 * Shared sweep timer and monotonic tick counter for WebSocket idle timeouts
 * @class
 */
export class NodeWebSocketIdleMonitor {
  /**
   * Maximum sweep interval in milliseconds
   */
  private static readonly maxIntervalMs: number = 1000

  /**
   * Minimum sweep interval in milliseconds
   */
  private static readonly minIntervalMs: number = 50

  /**
   * Sweep cadence in milliseconds
   */
  private readonly intervalMs: number

  /**
   * Ticks of inactivity required before closing a socket
   */
  private readonly timeoutTicks: number

  /**
   * Ticks of inactivity before emitting a keep-alive ping, or 0
   */
  private readonly pingTicks: number

  /**
   * Callback invoked on every sweep tick
   */
  private readonly onSweep: (
    tick: number,
    timeoutTicks: number,
    pingTicks: number,
  ) => void

  /**
   * Active unref'd interval handle, or null
   */
  private timer: RuntimeTimeout | null

  /**
   * Monotonic tick counter incremented on each sweep
   */
  private tick: number

  /**
   * @param idleTimeout idle limit in seconds
   * @param sendPings whether to send a midpoint keep-alive ping
   * @param onSweep callback run on each sweep tick
   */
  public constructor(
    idleTimeout: number,
    sendPings: boolean,
    onSweep: (tick: number, timeoutTicks: number, pingTicks: number) => void,
  ) {
    const timeoutMs = idleTimeout * 1000
    const intervalMs = Math.min(
      NodeWebSocketIdleMonitor.maxIntervalMs,
      Math.max(
        NodeWebSocketIdleMonitor.minIntervalMs,
        Math.floor(timeoutMs / 4),
      ),
    )
    const timeoutTicks = Math.max(1, Math.ceil(timeoutMs / intervalMs))
    const pingTicks =
      sendPings && timeoutMs >= 2000
        ? Math.max(1, Math.floor(timeoutTicks / 2))
        : 0

    this.intervalMs = intervalMs
    this.timeoutTicks = timeoutTicks
    this.pingTicks = pingTicks
    this.onSweep = onSweep
    this.timer = null
    this.tick = 0
  }

  /**
   * Current monotonic sweep tick
   */
  public get currentTick(): number {
    return this.tick
  }

  /**
   * Starts the shared unref'd sweep timer
   */
  public start(): void {
    if (this.timer !== null) return

    const timer = setInterval((): void => {
      this.tick += 1
      this.onSweep(this.tick, this.timeoutTicks, this.pingTicks)
    }, this.intervalMs)
    timer.unref()
    this.timer = timer
  }

  /**
   * Stops the shared sweep timer
   */
  public stop(): void {
    if (this.timer === null) return

    clearInterval(this.timer)
    this.timer = null
  }
}
