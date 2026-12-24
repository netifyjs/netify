import { ConsoleLogger, type Logger } from '../../../logger/index.ts'
import type { RuntimeTimeout } from '../../../runtime/types/index.ts'
import { News } from '../../../news/index.ts'
import type { ShardLink } from '../../link/index.ts'
import { SlotTable } from '../table/index.ts'
import type { SlotAnswer } from '../answer/index.ts'
import { SlotRebalance } from '../rebalance/index.ts'
import { type SlotSnapshot, SlotState } from '../state/index.ts'
import { SlotSurvey } from '../survey/index.ts'
import { SlotSync } from '../sync/index.ts'
import { SlotTransfer } from '../transfer/index.ts'
import type { SlotMover } from '../mover/index.ts'

/**
 * Settings for ShardSlots
 */
export type ShardSlotsOptions = {
  /**
   * Link between the shards
   */
  readonly link: ShardLink

  /**
   * Names this set of slots, the same on every shard
   */
  readonly name: string

  /**
   * Packs and unpacks what lives in a slot
   */
  readonly mover: SlotMover

  /**
   * Whether busy slots move to quiet shards, true by default
   */
  readonly balance?: boolean

  /**
   * Share of the mean load a shard may sit above it, 0.2 by default
   */
  readonly tolerance?: number

  /**
   * Milliseconds the cluster must hold still before free slots are taken, 3000 with discovery
   */
  readonly settle?: number

  /**
   * Most moves out at once, 4 by default
   */
  readonly concurrency?: number

  /**
   * Milliseconds between load reports to the balancer, 2000 by default
   */
  readonly interval?: number

  /**
   * Hears about moves that failed, the console by default
   */
  readonly logger?: Logger
}

/**
 * Counts since the slots opened
 */
export type ShardSlotsStats = {
  /**
   * Slots held now
   */
  readonly held: number

  /**
   * Slots on their way out now
   */
  readonly moving: number

  /**
   * Slots that moved out
   */
  readonly sent: number

  /**
   * Slots that moved in
   */
  readonly received: number

  /**
   * Free slots taken
   */
  readonly adopted: number

  /**
   * Moves the other shard turned down
   */
  readonly refused: number

  /**
   * Slots thrown away
   */
  readonly dropped: number
}

/**
 * Splits keys into slots and keeps every slot on exactly one shard as shards come, go and fill up
 * @class
 */
export class ShardSlots {
  /**
   * Milliseconds between upkeep rounds
   */
  private static readonly tickEvery: number = 250

  /**
   * Link between the shards
   */
  public readonly link: ShardLink

  /**
   * Names this set of slots
   */
  public readonly name: string

  /**
   * Shared ownership ledger and gossip state
   */
  private readonly state: SlotState

  /**
   * Free-slot survey and reservation coordinator
   */
  private readonly survey: SlotSurvey

  /**
   * Swaps tables with shards that missed something
   */
  private readonly sync: SlotSync

  /**
   * Slot migration coordinator
   */
  private readonly transfer: SlotTransfer

  /**
   * Load reporter and balancer coordinator
   */
  private readonly rebalance: SlotRebalance

  /**
   * Called for each shard that joins
   */
  private readonly joined: (shard: number) => void

  /**
   * Called for each shard that leaves
   */
  private readonly left: (shard: number) => void

  /**
   * Called for each shard whose connection drops
   */
  private readonly lost: (shard: number) => void

  /**
   * Called if this shard loses its place
   */
  private readonly fenced: () => void

  /**
   * Called once the link closes
   */
  private readonly closed: () => void

  /**
   * Runs upkeep
   */
  private timer: RuntimeTimeout | null

  /**
   * Settles drain, or null
   */
  private emptied: PromiseWithResolvers<undefined> | null

  /**
   * Sets up slots, use of to start
   * @param options link, name and mover
   */
  private constructor(options: ShardSlotsOptions) {
    const logger = options.logger ?? new ConsoleLogger()
    const settle = options.settle ?? (options.link.members.isDynamic ? 3000 : 0)
    const concurrency = options.concurrency ?? 4
    const interval = options.interval ?? 2000

    this.link = options.link
    this.name = options.name
    this.state = new SlotState(
      options.link,
      options.name,
      options.mover,
      logger,
      (shard: number): void => {
        this.sync.owe(shard)
      },
    )
    this.sync = new SlotSync(this.state, (): void => {
      this.tick()
    })
    this.survey = new SlotSurvey(this.state, settle)
    this.transfer = new SlotTransfer(
      this.state,
      concurrency,
      this.survey,
      (): void => {
        this.checkEmpty()
      },
    )
    this.rebalance = new SlotRebalance(
      this.state,
      options.balance !== false,
      options.tolerance,
      interval,
    )
    this.timer = null
    this.emptied = null
    this.joined = (shard: number): void => {
      this.sync.greet(shard)
      this.changed()
    }
    this.lost = (shard: number): void => {
      this.sync.owe(shard)
    }
    this.left = (shard: number): void => {
      this.state.dropShard(shard)
      this.sync.dropShard(shard)
      this.rebalance.dropShard(shard)
      this.survey.noteLeave(shard, this.link.members.grace)
      this.changed()
    }
    this.closed = (): void => {
      this.close()
    }
    this.fenced = (): void => {
      this.fence()
    }
  }

  /**
   * Starts keeping slots on a link
   * @param options link, name and mover
   */
  public static of(options: ShardSlotsOptions): ShardSlots {
    const reason = ShardSlots.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    const slots = new ShardSlots(options)
    slots.listen()
    slots.state.retarget()
    slots.tick()
    slots.timer = setInterval((): void => {
      slots.tick()
    }, ShardSlots.tickEvery)
    slots.timer.unref()
    News.shared.slots(slots)
    return slots
  }

  /**
   * The slot a key falls in
   * @param key a zone, room or player
   */
  public static slotOf(key: string | number): number {
    return SlotTable.slotOf(key)
  }

  /**
   * The shard holding a key, or null
   * @param key a zone, room or player
   */
  public ownerOf(key: string | number): number | null {
    return this.state.ownerOfSlot(SlotTable.slotOf(key))
  }

  /**
   * The shard holding a slot, or null
   * @param slot the slot
   */
  public ownerOfSlot(slot: number): number | null {
    return this.state.ownerOfSlot(slot)
  }

  /**
   * Whether this shard serves a key, frozen slots included
   * @param key a zone, room or player
   */
  public owns(key: string | number): boolean {
    return this.state.holds(SlotTable.slotOf(key))
  }

  /**
   * Whether this shard serves a slot, frozen included
   * @param slot the slot
   */
  public holds(slot: number): boolean {
    return this.state.holds(slot)
  }

  /**
   * Whether this shard is serving a slot right now, frozen ones not included
   * @param slot the slot
   */
  public serves(slot: number): boolean {
    return this.state.serves(slot)
  }

  /**
   * Resolves once a slot isn't on the move
   * @param slot the slot
   */
  public whenSettled(slot: number): Promise<undefined> {
    return this.state.whenSettled(slot)
  }

  /**
   * Counts since the slots opened
   */
  public get stats(): ShardSlotsStats {
    return this.state.stats()
  }

  /**
   * Moves every slot to other shards and waits for the last one or the timeout
   * @param timeout most milliseconds to wait, 30000 by default
   */
  public async drain(timeout = 30000): Promise<void> {
    if (!(timeout >= 0)) throw new RangeError('Timeout is invalid')

    const self = this.link.id
    if (!this.state.draining.has(self)) {
      this.state.draining.add(self)
      this.state.tell('drain', self)
      this.state.retarget()
    }

    this.checkEmpty()
    if (this.state.count === 0) return

    this.emptied ??= Promise.withResolvers<undefined>()
    const late = Promise.withResolvers<boolean>()
    const timer = setTimeout((): void => {
      late.resolve(true)
    }, timeout)

    const timedOut = await Promise.race<boolean>([
      this.emptied.promise.then((): boolean => false),
      late.promise,
    ])
    clearTimeout(timer)
    if (timedOut && this.state.count > 0) {
      this.state.logger.warn(
        { slots: this.state.count },
        'Slots were left behind',
      )
    }
  }

  /**
   * Stops serving slots and stops answering other shards
   */
  public close(): void {
    if (this.timer !== null) clearInterval(this.timer)
    this.timer = null
    this.state.close()
    this.link
      .unhandle(this.state.topic('claims'))
      .unhandle(this.state.topic('adopt'))
      .unhandle(this.state.topic('holds'))
      .unhandle(this.state.topic('table'))
      .off(this.state.topic('owner'))
      .off(this.state.topic('load'))
      .off(this.state.topic('override'))
      .off(this.state.topic('drain'))
    this.link.events.off('join', this.joined)
    this.link.events.off('leave', this.left)
    this.link.events.off('fence', this.fenced)
    this.link.events.off('close', this.closed)
    this.link.events.off('lost', this.lost)
    this.emptied?.resolve(undefined)
    this.emptied = null
  }

  /**
   * Checks the options
   * @param options what the caller passed in
   */
  private static refusal(options: ShardSlotsOptions): string | null {
    if (!options.link.isOpen) return 'Link is closed'
    if (options.link.members.isFenced) return 'Link is fenced'
    if (options.name === '') return 'Name is empty'

    const concurrency = options.concurrency ?? 4
    if (!Number.isInteger(concurrency) || concurrency < 1) {
      return 'Concurrency is invalid'
    }

    const settle = options.settle ?? 0
    if (!Number.isFinite(settle) || settle < 0) return 'Settle is invalid'

    const interval = options.interval ?? 2000
    if (!Number.isInteger(interval) || interval < 10) {
      return 'Interval is invalid'
    }

    return null
  }

  /**
   * Answers the other shards
   */
  private listen(): void {
    this.link
      .handle(
        this.state.topic('claims'),
        (data: unknown, from: number): number[] => {
          this.meet(from)
          return this.survey.claims(data, from)
        },
      )
      .handle(
        this.state.topic('adopt'),
        (data: unknown, from: number): boolean[] =>
          this.transfer.adopt(data, from),
      )
      .handle(this.state.topic('holds'), (data: unknown): SlotAnswer =>
        this.transfer.answer(String(data)),
      )
      .handle(
        this.state.topic('table'),
        (data: unknown, from: number): SlotSnapshot => {
          this.meet(from)
          return this.sync.answer(data, from)
        },
      )
      .on(this.state.topic('owner'), (data: unknown, from: number): void => {
        this.meet(from)
        this.state.hear(data, from)
      })
      .on(this.state.topic('load'), (data: unknown, from: number): void => {
        this.rebalance.record(from, data)
      })
      .on(this.state.topic('override'), (data: unknown, from: number): void => {
        if (from !== this.state.coordinator()) return

        this.state.steer(data)
      })
      .on(this.state.topic('drain'), (data: unknown): void => {
        if (typeof data !== 'number' || !this.link.members.has(data)) return

        this.state.draining.add(data)
        this.state.retarget()
      })
    this.link.events.on('join', this.joined)
    this.link.events.on('leave', this.left)
    this.link.events.on('fence', this.fenced)
    this.link.events.on('close', this.closed)
    this.link.events.on('lost', this.lost)
  }

  /**
   * Holds back from free slots after hearing from a shard not listed yet
   * @param from the shard
   */
  private meet(from: number): void {
    if (!this.link.members.has(from)) this.survey.noteChange()
  }

  /**
   * Notes a change of members
   */
  private changed(): void {
    this.survey.noteChange()
    this.state.retarget()
  }

  /**
   * One round of upkeep
   */
  private tick(): void {
    if (this.state.stopped) return

    const now = performance.now()
    this.sync.run(now)
    this.transfer.shed()
    this.checkEmpty()
    if (this.sync.isCaughtUp && this.survey.shouldRun(now)) {
      void this.survey.run(now)
    }

    if (!this.rebalance.due(now)) return

    this.rebalance.run(now)
    this.transfer.prune(now)
    this.survey.prune(now)
  }

  /**
   * Settles drain once nothing is held, or once there's nowhere left to go
   */
  private checkEmpty(): void {
    const emptied = this.emptied
    if (emptied === null) return

    const nowhere = this.link.members.ids.every((shard: number): boolean =>
      this.state.draining.has(shard),
    )
    if (this.state.count > 0 && !nowhere) return

    this.emptied = null
    emptied.resolve(undefined)
  }

  /**
   * Throws everything away after this shard lost its place
   */
  private fence(): void {
    this.state.fence()
    this.close()
  }
}
