import type { Logger } from '../../../logger/index.ts'
import type { LinkListeners, ShardEventMap } from '../listeners/index.ts'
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
   * Who hears about joins, losses and the close
   */
  public readonly listeners: LinkListeners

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
    this.listeners = {
      join: new Set<ShardEventMap['join']>(),
      leave: new Set<ShardEventMap['leave']>(),
      fence: new Set<ShardEventMap['fence']>(),
      close: new Set<ShardEventMap['close']>(),
      lost: new Set<ShardEventMap['lost']>(),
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
   * Tells everyone who listens for an event
   * @param name the event
   * @param call calls one listener
   */
  public tell<Name extends keyof ShardEventMap>(
    name: Name,
    call: (listener: ShardEventMap[Name]) => void,
  ): void {
    for (const listener of [...this.listeners[name]]) {
      try {
        call(listener)
      } catch (err) {
        this.logger.warn({ err, event: name }, 'Shard listener failed')
      }
    }
  }

  /**
   * Marks the link as closed
   */
  public close(): void {
    this.closed = true
  }
}
