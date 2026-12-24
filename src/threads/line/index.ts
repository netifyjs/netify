import type { ThreadInbox } from '../inbox/index.ts'
import type { ThreadOutbox } from '../outbox/index.ts'

/**
 * One side of the shared memory between two threads
 * @class
 */
export class ThreadLine {
  /**
   * Longest it looks for more before sleeping, in ms
   */
  private static readonly patience: number = 0.05

  /**
   * Longest gap that counts as a quick answer, in ms
   */
  private static readonly gap: number = 0.2

  /**
   * Quick answers in a row before it looks again
   */
  private static readonly streak: number = 8

  /**
   * Records from the other thread
   */
  private readonly inbox: ThreadInbox

  /**
   * Records for the other thread
   */
  private readonly outbox: ThreadOutbox

  /**
   * Looks for more on the next turn
   */
  private readonly looker: () => void

  /**
   * Quick answers in a row
   */
  private quick: number

  /**
   * Whether a look is booked
   */
  private looking: boolean

  /**
   * When it last found something
   */
  private found: number

  /**
   * @param inbox records from the other thread
   * @param outbox records for the other thread
   */
  public constructor(inbox: ThreadInbox, outbox: ThreadOutbox) {
    this.inbox = inbox
    this.outbox = outbox
    this.looker = (): void => {
      this.looking = false
      this.look()
    }
    this.quick = 0
    this.looking = false
    this.found = 0
  }

  /**
   * Handles a knock from the other thread
   */
  public woken(): void {
    this.outbox.push()
    if (this.looking) return

    const now = performance.now()
    this.quick = now - this.found < ThreadLine.gap ? this.quick + 1 : 0
    this.found = now
    this.inbox.sleep(false)
    this.look()
  }

  /**
   * Reads what's there, then looks again or sleeps
   */
  private look(): void {
    const hasMore = this.inbox.drain()
    if (this.quick >= ThreadLine.streak) {
      const now = performance.now()
      if (hasMore) this.found = now
      if (now - this.found < ThreadLine.patience) {
        this.again()
        return
      }

      this.quick = 0
    }

    this.inbox.sleep(true)
    if (this.inbox.isEmpty) return

    this.inbox.sleep(false)
    this.again()
  }

  /**
   * Books another look
   */
  private again(): void {
    this.looking = true
    setImmediate(this.looker)
  }
}
