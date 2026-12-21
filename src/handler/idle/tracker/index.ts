/**
 * Reads only, writes only, or neither
 */
export type IdleState = 'reader' | 'writer' | 'all'

/**
 * Tracks read and write activity timestamps and first-idle flags
 * @class
 */
export class IdleTracker {
  /**
   * Reader idle hasn't fired yet
   */
  private readerFirst: boolean

  /**
   * Writer idle hasn't fired yet
   */
  private writerFirst: boolean

  /**
   * All idle hasn't fired yet
   */
  private allFirst: boolean

  /**
   * Inside a read batch
   */
  private reading: boolean

  /**
   * End of the last read batch
   */
  private lastRead: number

  /**
   * Time of the last finished write
   */
  private lastWrite: number

  /**
   * Sets initial idle state
   */
  public constructor() {
    this.readerFirst = true
    this.writerFirst = true
    this.allFirst = true
    this.reading = false
    this.lastRead = 0
    this.lastWrite = 0
  }

  /**
   * Whether a read batch is currently in flight
   */
  public get isReading(): boolean {
    return this.reading
  }

  /**
   * Resets clocks and first-idle flags to a starting timestamp
   * @param now current monotonic timestamp
   */
  public reset(now: number): void {
    this.lastRead = now
    this.lastWrite = now
    this.reading = false
    this.readerFirst = true
    this.writerFirst = true
    this.allFirst = true
  }

  /**
   * Marks a read batch as started
   */
  public markReadStart(): void {
    this.reading = true
    this.readerFirst = true
    this.allFirst = true
  }

  /**
   * Marks a read batch as finished
   */
  public markReadEnd(): void {
    this.reading = false
    this.lastRead = performance.now()
  }

  /**
   * Stamps a finished write
   */
  public markWrite(): void {
    this.lastWrite = performance.now()
    this.writerFirst = true
    this.allFirst = true
  }

  /**
   * Claims the first event since activity
   * @param state which timeout fired
   */
  public spend(state: IdleState): boolean {
    if (state === 'reader') {
      const first = this.readerFirst
      this.readerFirst = false
      return first
    }

    if (state === 'writer') {
      const first = this.writerFirst
      this.writerFirst = false
      return first
    }

    const first = this.allFirst
    this.allFirst = false
    return first
  }

  /**
   * Most recent activity timestamp for the given state
   * @param state which clock to read
   */
  public lastActivity(state: IdleState): number {
    if (state === 'reader') return this.lastRead
    if (state === 'writer') return this.lastWrite

    return Math.max(this.lastRead, this.lastWrite)
  }
}
