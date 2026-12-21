import type { Logger } from '../../../logger/index.ts'
import type { LinkTally } from '../tally/index.ts'

/**
 * What every part of one link shares
 * @class
 */
export class LinkContext {
  /**
   * This shard
   */
  public readonly id: number

  /**
   * Names this process, new on every start
   */
  public readonly instance: string

  /**
   * Request and dial timeout in milliseconds
   */
  public readonly timeout: number

  /**
   * Biggest message in bytes
   */
  public readonly maxMessageSize: number

  /**
   * Hears about whatever goes wrong
   */
  public readonly logger: Logger

  /**
   * Running totals
   */
  public readonly tally: LinkTally

  /**
   * Set by close
   */
  private closed: boolean

  /**
   * @param id this shard
   * @param instance names this process
   * @param timeout request and dial timeout in milliseconds
   * @param maxMessageSize biggest message in bytes
   * @param logger hears about whatever goes wrong
   */
  public constructor(
    id: number,
    instance: string,
    timeout: number,
    maxMessageSize: number,
    logger: Logger,
  ) {
    this.id = id
    this.instance = instance
    this.timeout = timeout
    this.maxMessageSize = maxMessageSize
    this.logger = logger
    this.tally = {
      sent: 0,
      received: 0,
      requests: 0,
      failures: 0,
      connects: 0,
      drops: 0,
      shed: 0,
      refused: 0,
      handoffs: 0,
      claimed: 0,
      recalled: 0,
      expired: 0,
    }
    this.closed = false
  }

  /**
   * Whether the link closed
   */
  public get isClosed(): boolean {
    return this.closed
  }

  /**
   * Marks the link as closed
   */
  public close(): void {
    this.closed = true
  }
}
