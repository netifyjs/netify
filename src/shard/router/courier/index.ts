import { ConsoleLogger, type Logger } from '../../../logger/index.ts'
import type { ShardLink } from '../../link/index.ts'
import type { RouteOwners } from '../owners/index.ts'
import type { RouteTally } from '../tally/index.ts'
import { RouteWire } from '../wire/index.ts'

/**
 * Receives a fire-and-forget key-routed message
 * @param data message payload
 * @param from shard that sent the message
 * @param key string form of the routed key
 */
export type RouteListener<T = unknown> = (
  data: T,
  from: number,
  key: string,
) => void

/**
 * Carries routed fire-and-forget messages to whoever owns their key
 * @class
 */
export class RouteCourier {
  /**
   * Most messages held waiting for moving slots
   */
  private static readonly maxHeld: number = 4096

  /**
   * Inter-shard transport link
   */
  private readonly link: ShardLink

  /**
   * Topic formatting and wire envelope helper
   */
  private readonly wire: RouteWire

  /**
   * Looks up who owns a key
   */
  private readonly owners: RouteOwners

  /**
   * Keeps count of what goes through
   */
  private readonly tally: RouteTally

  /**
   * Hears about dropped or failed routed messages
   */
  private readonly logger: Logger

  /**
   * Listeners by topic
   */
  private readonly listeners: Map<string, RouteListener>

  /**
   * Messages waiting for moving slots
   */
  private held: number

  /**
   * Whether the current full hold queue was already logged
   */
  private full: boolean

  /**
   * Closed yet
   */
  private closed: boolean

  /**
   * @param link inter-shard transport link
   * @param wire topic formatting and wire envelope helper
   * @param owners looks up who owns a key
   * @param tally keeps count of what goes through
   * @param logger hears about dropped or failed routed messages
   */
  public constructor(
    link: ShardLink,
    wire: RouteWire,
    owners: RouteOwners,
    tally: RouteTally,
    logger: Logger = new ConsoleLogger(),
  ) {
    this.link = link
    this.wire = wire
    this.owners = owners
    this.tally = tally
    this.logger = logger
    this.listeners = new Map<string, RouteListener>()
    this.held = 0
    this.full = false
    this.closed = false
  }

  /**
   * Messages waiting for moving slots
   */
  public get waiting(): number {
    return this.held
  }

  /**
   * Listens for messages on a routed topic
   * @param topic routed topic name
   * @param listener receives routed payloads
   */
  public register(topic: string, listener: RouteListener): void {
    this.listeners.set(topic, listener)
    this.link.on(
      this.wire.sendTopic(topic),
      (payload: unknown, from: number): void => {
        const entry = RouteWire.unpackEntry(payload)
        if (entry === null) return

        const [key, data] = entry
        if (this.owners.isAway(key)) {
          if (this.closed) return

          if (this.held >= RouteCourier.maxHeld) {
            if (!this.full) {
              this.full = true
              this.logger.warn({ topic, from }, 'Routed hold queue is full')
            }

            this.tally.dropped += 1

            return
          }

          this.held += 1
          void this.redirect(topic, payload as readonly unknown[], from)
          return
        }

        this.tally.received += 1
        listener(data, RouteWire.senderOf(payload) ?? from, String(key))
      },
    )
  }

  /**
   * Sends a message to the shard owning a key, false if there's nowhere to go
   * @param key routing key
   * @param topic routed topic name
   * @param data message payload
   */
  public send(key: string | number, topic: string, data: unknown): boolean {
    if (this.closed) return false

    const owner = this.owners.ownerOf(key)
    if (owner === null) return false

    if (owner === this.link.id) {
      if (this.owners.isAway(key)) {
        if (this.held >= RouteCourier.maxHeld) return false

        this.held += 1
        void this.redirect(topic, [key, data], owner)
        return true
      }

      this.deliver(topic, data, this.link.id, key)
      return true
    }

    if (!this.link.members.has(owner)) return false

    return this.link.send(owner, this.wire.sendTopic(topic), [key, data])
  }

  /**
   * Stops listening on every topic
   */
  public close(): void {
    this.closed = true
    this.full = false
    for (const topic of this.listeners.keys()) {
      this.link.off(this.wire.sendTopic(topic))
    }

    this.listeners.clear()
  }

  /**
   * Hands a message to its listener here
   * @param topic routed topic name
   * @param data message payload
   * @param from the shard it came from
   * @param key routing key
   */
  private deliver(
    topic: string,
    data: unknown,
    from: number,
    key: string | number,
  ): void {
    const listener = this.listeners.get(topic)
    if (listener === undefined) return

    this.tally.received += 1
    listener(data, from, String(key))
  }

  /**
   * Delivers a message whose slot is moving, or passes it on once
   * @param topic routed topic name
   * @param payload what came in
   * @param from the shard it came from
   */
  private async redirect(
    topic: string,
    payload: readonly unknown[],
    from: number,
  ): Promise<void> {
    try {
      const [key, data] = payload as readonly [string | number, unknown]
      await this.owners.settled(key, null)
      if (this.closed || !this.link.isOpen) return

      const owner = this.owners.ownerOf(key)
      if (owner === this.link.id && !this.owners.isAway(key)) {
        this.deliver(topic, data, RouteWire.senderOf(payload) ?? from, key)
        return
      }

      const isPassed =
        owner !== null &&
        owner !== this.link.id &&
        RouteWire.senderOf(payload) === null &&
        this.link.members.has(owner) &&
        this.link.send(owner, this.wire.sendTopic(topic), [key, data, from])
      if (!isPassed) this.tally.dropped += 1
    } catch (err) {
      this.logger.warn({ err, topic, from }, 'Routed redirect failed')
    } finally {
      this.held -= 1
      if (this.held < RouteCourier.maxHeld) this.full = false
    }
  }
}
