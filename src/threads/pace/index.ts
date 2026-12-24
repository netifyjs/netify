/**
 * Tells a quiet thread from a busy one by the records in a turn
 * @class
 */
export class ThreadPace {
  /**
   * Ends the turn
   */
  private readonly ender: () => void

  /**
   * Records seen this turn
   */
  private records: number

  /**
   * Whether the last turn had more than one
   */
  private busy: boolean

  /**
   * Starts out quiet
   */
  public constructor() {
    this.ender = (): void => {
      this.busy = this.records > 1
      this.records = 0
    }
    this.records = 0
    this.busy = false
  }

  /**
   * Whether records wait for the end of the turn
   */
  public get isBusy(): boolean {
    return this.busy
  }

  /**
   * Counts a record
   */
  public note(): void {
    this.records += 1
    if (this.records === 1) setImmediate(this.ender)
  }
}
