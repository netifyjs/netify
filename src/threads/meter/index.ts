/**
 * Works out how much of a core this thread uses
 * @class
 */
export class ThreadMeter {
  /**
   * Milliseconds it had worked at the last look
   */
  private worked: number

  /**
   * Time of the last look
   */
  private since: number

  /**
   * Starts counting
   */
  public constructor() {
    this.worked = ThreadMeter.work()
    this.since = performance.now()
  }

  /**
   * Share of a core since the last look
   */
  public read(): number {
    const now = performance.now()
    const worked = ThreadMeter.work()
    const share = (worked - this.worked) / Math.max(1, now - this.since)

    this.worked = worked
    this.since = now
    return Math.max(0, Math.min(1, share))
  }

  /**
   * Milliseconds this thread has worked, from the event loop on Node.js 22
   */
  private static work(): number {
    const clock: Partial<Pick<NodeJS.Process, 'threadCpuUsage'>> = process
    if (clock.threadCpuUsage === undefined) {
      return performance.eventLoopUtilization().active
    }

    const { user, system } = clock.threadCpuUsage()
    return (user + system) / 1000
  }
}
