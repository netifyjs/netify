import type { PeerEngine } from '../../peer/index.ts'

/**
 * Peers the tick looks at, with quiet ones set aside
 * @class
 */
export class RestingWheel {
  /**
   * Milliseconds each slot of resting peers covers
   */
  private static readonly step: number = 50

  /**
   * Peers every tick looks at
   */
  public readonly awake: Set<PeerEngine>

  /**
   * Quiet peers by the slot they wake in
   */
  private readonly resting: Map<number, Set<PeerEngine>>

  /**
   * Last slot whose peers were woken
   */
  private wokenTo: number

  /**
   * Starts with nobody on it
   */
  public constructor() {
    this.awake = new Set<PeerEngine>()
    this.resting = new Map<number, Set<PeerEngine>>()
    this.wokenTo = 0
  }

  /**
   * Puts a new peer among the awake ones
   * @param engine the peer
   */
  public add(engine: PeerEngine): void {
    this.awake.add(engine)
  }

  /**
   * Takes a peer off the wheel
   * @param engine the peer
   */
  public remove(engine: PeerEngine): void {
    this.rouse(engine)
    this.awake.delete(engine)
  }

  /**
   * Wakes a resting peer
   * @param engine the peer
   */
  public rouse(engine: PeerEngine): void {
    const slot = engine.restingIn
    if (slot < 0) return

    const resting = this.resting.get(slot)
    resting?.delete(engine)
    if (resting?.size === 0) this.resting.delete(slot)
    engine.restingIn = -1
    this.awake.add(engine)
  }

  /**
   * Sets a peer aside if it's quiet for long enough
   * @param engine the peer
   * @param until next time it needs looking at in ms
   * @param now current time in ms
   */
  public rest(engine: PeerEngine, until: number, now: number): void {
    const step = RestingWheel.step
    if (until - now < step * 2) return

    const slot = Math.floor(until / step)
    const resting = this.resting.get(slot)
    if (resting === undefined) {
      this.resting.set(slot, new Set<PeerEngine>([engine]))
    } else {
      resting.add(engine)
    }

    engine.restingIn = slot
    this.awake.delete(engine)
  }

  /**
   * Wakes the peers whose slot has come
   * @param now current time in ms
   */
  public turn(now: number): void {
    const slot = Math.floor(now / RestingWheel.step)
    if (this.resting.size === 0) {
      this.wokenTo = slot
      return
    }

    for (let due = this.wokenTo + 1; due <= slot; due++) {
      const resting = this.resting.get(due)
      if (resting === undefined) continue

      this.resting.delete(due)
      for (const engine of resting) {
        engine.restingIn = -1
        this.awake.add(engine)
      }
    }

    this.wokenTo = slot
  }

  /**
   * Forgets everyone
   */
  public clear(): void {
    this.awake.clear()
    this.resting.clear()
  }
}
