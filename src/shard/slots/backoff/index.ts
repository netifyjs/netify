/**
 * How long a refused slot is left alone
 */
type Refusal = {
  /**
   * The shard that turned it down
   */
  readonly to: number

  /**
   * Times in a row it said no
   */
  readonly failures: number

  /**
   * Clock time of the next try
   */
  readonly until: number
}

/**
 * Spaces out offers of slots that keep getting turned down
 * @class
 */
export class SlotBackoff {
  /**
   * Milliseconds before the second offer
   */
  private static readonly firstDelay: number = 250

  /**
   * Most milliseconds between offers
   */
  private static readonly maxDelay: number = 8000

  /**
   * Refused slots
   */
  private readonly refusals: Map<number, Refusal>

  /**
   * Nothing refused yet
   */
  public constructor() {
    this.refusals = new Map<number, Refusal>()
  }

  /**
   * Notes a refusal and doubles the wait
   * @param slot the slot
   * @param to the shard that turned it down
   * @param now clock time
   */
  public refuse(slot: number, to: number, now: number): void {
    const known = this.refusals.get(slot)
    const failures = known?.to === to ? known.failures + 1 : 1
    const delay = Math.min(
      SlotBackoff.maxDelay,
      SlotBackoff.firstDelay * 2 ** (failures - 1),
    )
    this.refusals.set(slot, { to, failures, until: now + delay })
  }

  /**
   * Whether it's too soon to offer a slot to the same shard
   * @param slot the slot
   * @param to the shard
   * @param now clock time
   */
  public blocks(slot: number, to: number, now: number): boolean {
    const known = this.refusals.get(slot)

    return known?.to === to && now < known.until
  }

  /**
   * Forgets a slot that found a home
   * @param slot the slot
   */
  public clear(slot: number): void {
    this.refusals.delete(slot)
  }
}
