import { resolved } from '../../resolved/index.ts'

/**
 * Keeps a flush from overtaking writes that async handlers are still holding
 * @class
 */
export class WriteTracker {
  /**
   * Call stack of contexts currently inside a write
   */
  private readonly owners: object[]

  /**
   * Parallel to owners, flips to true once that call passes its write on
   */
  private readonly forwards: boolean[]

  /**
   * How many calls are on the stack
   */
  private depth: number

  /**
   * Writes still stuck inside a handler
   */
  private pending: number

  /**
   * Set when a flush arrived early, so late writes flush as they land
   */
  private carried: boolean

  /**
   * Starts out with nothing in flight
   */
  public constructor() {
    this.owners = []
    this.forwards = []
    this.depth = 0
    this.pending = 0
    this.carried = false
  }

  /**
   * True while an early flush is still owed to late writes
   */
  public get flushCarried(): boolean {
    return this.carried
  }

  /**
   * Pushes a call onto the stack and hands back its depth
   * @param owner context whose write is about to run
   */
  public begin(owner: object): number {
    const depth = this.depth

    this.owners[depth] = owner
    this.forwards[depth] = false
    this.depth = depth + 1
    this.pending += 1
    return depth
  }

  /**
   * Unwinds the stack and, if the write wasn't forwarded, waits for it to settle
   * @param depth what begin gave back
   * @param result promise the handler returned
   */
  public returned(depth: number, result: Promise<void>): void {
    const forwarded = this.forwards[depth] === true

    this.depth = depth
    if (forwarded) return
    if (result === resolved) {
      this.finish()
      return
    }

    void result.then(
      (): void => {
        this.finish()
      },
      (): void => {
        this.finish()
      },
    )
  }

  /**
   * Only counts when owner is the call on top of the stack, and only once
   * @param owner context passing its write along
   */
  public forwarded(owner: object): void {
    const top = this.depth - 1

    if (top < 0 || this.owners[top] !== owner || this.forwards[top] === true) {
      return
    }

    this.forwards[top] = true
    this.finish()
  }

  /**
   * Remembers the flush if any writes are still stuck in handlers
   */
  public requestFlush(): void {
    if (this.pending > 0) this.carried = true
  }

  /**
   * Drops the pending count and clears the carried flush at zero
   */
  private finish(): void {
    this.pending -= 1

    if (this.pending === 0) this.carried = false
  }
}
