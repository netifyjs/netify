import type { ReliablePeer } from '../../peer/index.ts'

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
  public readonly awake: Set<ReliablePeer>

  /**
   * Quiet peers by the slot they wake in
   */
  private readonly resting: Map<number, Set<ReliablePeer>>

  /**
   * Last slot whose peers were woken
   */
  private wokenTo: number

  /**
   * Starts with nobody on it
   */
  public constructor() {
    this.awake = new Set<ReliablePeer>()
    this.resting = new Map<number, Set<ReliablePeer>>()
    this.wokenTo = 0
  }

  /**
   * Puts a new peer among the awake ones
   * @param peer the peer
   */
  public add(peer: ReliablePeer): void {
    this.awake.add(peer)
  }

  /**
   * Takes a peer off the wheel
   * @param peer the peer
   */
  public remove(peer: ReliablePeer): void {
    this.rouse(peer)
    this.awake.delete(peer)
  }

  /**
   * Wakes a resting peer
   * @param peer the peer
   */
  public rouse(peer: ReliablePeer): void {
    const slot = peer.restingIn
    if (slot < 0) return

    const resting = this.resting.get(slot)
    resting?.delete(peer)
    if (resting?.size === 0) this.resting.delete(slot)
    peer.restingIn = -1
    this.awake.add(peer)
  }

  /**
   * Sets a peer aside if it's quiet for long enough
   * @param peer the peer
   * @param until next time it needs looking at in ms
   * @param now current time in ms
   */
  public rest(peer: ReliablePeer, until: number, now: number): void {
    const step = RestingWheel.step
    if (until - now < step * 2) return

    const slot = Math.floor(until / step)
    const resting = this.resting.get(slot)
    if (resting === undefined) {
      this.resting.set(slot, new Set<ReliablePeer>([peer]))
    } else {
      resting.add(peer)
    }

    peer.restingIn = slot
    this.awake.delete(peer)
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
      for (const peer of resting) {
        peer.restingIn = -1
        this.awake.add(peer)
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
