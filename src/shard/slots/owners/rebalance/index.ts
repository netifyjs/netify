import { SlotBalancer, type SlotLoad } from '../../balancer/index.ts'
import { SlotTable } from '../../table/index.ts'
import type { SlotState } from '../state/index.ts'

/**
 * Reports local slot weights and plans balancing overrides on the coordinator
 * @class
 */
export class SlotRebalance {
  /**
   * Most moves the balancer plans at once
   */
  private static readonly planLimit: number = 32

  /**
   * Shared slot ownership ledger
   */
  private readonly state: SlotState

  /**
   * Picks moves, or null with balancing off
   */
  private readonly balancer: SlotBalancer | null

  /**
   * Milliseconds between load reports
   */
  private readonly interval: number

  /**
   * Latest load from each shard, for the balancer
   */
  private readonly loads: Map<number, SlotLoad>

  /**
   * Clock time each load came in
   */
  private readonly reportedAt: Map<number, number>

  /**
   * Clock time load was last reported
   */
  private lastReport: number

  /**
   * @param state shared slot ownership ledger
   * @param enabled whether automatic balancing is enabled
   * @param tolerance share of the mean a shard may sit above it
   * @param interval milliseconds between load reports
   */
  public constructor(
    state: SlotState,
    enabled: boolean,
    tolerance: number | undefined,
    interval: number,
  ) {
    this.state = state
    this.balancer = !enabled
      ? null
      : new SlotBalancer(
          tolerance === undefined
            ? {}
            : {
                /**
                 * Share of the mean a shard may sit above it
                 */
                tolerance,
              },
        )
    this.interval = interval
    this.loads = new Map<number, SlotLoad>()
    this.reportedAt = new Map<number, number>()
    this.lastReport = performance.now()
  }

  /**
   * Forgets cached load metrics for a shard that left
   * @param shard the shard that left
   */
  public dropShard(shard: number): void {
    this.loads.delete(shard)
    this.reportedAt.delete(shard)
  }

  /**
   * Whether the reporting interval has elapsed
   * @param now the clock
   */
  public due(now: number): boolean {
    if (now - this.lastReport < this.interval) return false

    this.lastReport = now
    return true
  }

  /**
   * Sends local load weights and computes balancing overrides on the coordinator
   * @param now the clock
   */
  public run(now: number): void {
    this.report(now)
    this.balance(now)
  }

  /**
   * Keeps a shard's load for the balancer
   * @param shard who sent it
   * @param data slot and weight pairs
   * @param now the clock
   */
  public record(shard: number, data: unknown, now = performance.now()): void {
    if (!Array.isArray(data)) return

    const load = new Map<number, number>()
    for (let index = 0; index + 1 < data.length; index += 2) {
      const slot: unknown = data[index]
      const weight: unknown = data[index + 1]
      if (!SlotTable.isSlot(slot) || typeof weight !== 'number') continue
      if (Number.isFinite(weight) && weight > 0) load.set(slot, weight)
    }

    this.loads.set(shard, load)
    this.reportedAt.set(shard, now)
  }

  /**
   * Sends the weight of each busy slot to the balancer
   * @param now the clock
   */
  private report(now: number): void {
    if (this.balancer === null) return

    const weights: number[] = []
    for (let slot = 0; slot < SlotTable.size; slot++) {
      if (this.state.held[slot] !== 1) continue

      const weight = this.state.mover.weight(slot)
      if (weight > 0) weights.push(slot, weight)
    }

    const coordinator = this.state.coordinator()
    if (coordinator === this.state.link.id) {
      this.record(coordinator, weights, now)
    } else {
      this.state.link.send(coordinator, this.state.topic('load'), weights)
    }
  }

  /**
   * Moves busy slots if the shards are uneven on the coordinator
   * @param now the clock
   */
  private balance(now: number): void {
    const balancer = this.balancer
    if (balancer === null || this.state.coordinator() !== this.state.link.id) {
      return
    }

    const loads = new Map<number, SlotLoad>()
    for (const shard of this.state.link.members) {
      if (this.state.draining.has(shard)) continue

      const at = this.reportedAt.get(shard)
      const load = this.loads.get(shard)
      if (at === undefined || load === undefined) return
      if (now - at > this.interval * 3) return

      loads.set(shard, load)
    }

    const shifts = balancer.plan(loads, SlotRebalance.planLimit)
    if (shifts.length === 0) return

    const staying = this.state.link.members.filter(
      (shard: number): boolean => !this.state.draining.has(shard),
    )
    const pairs: number[] = []
    for (const shift of shifts) {
      const usual = SlotTable.highest(shift.slot, staying)
      pairs.push(shift.slot, shift.to === usual ? SlotTable.nobody : shift.to)
    }

    this.state.steer(pairs)
    this.state.link.broadcast(this.state.topic('override'), pairs)
    this.loads.clear()
    this.reportedAt.clear()
  }
}
