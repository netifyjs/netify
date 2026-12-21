import type { PeerOptions } from '../options/index.ts'
import type { PeerRtt } from '../rtt/index.ts'

/**
 * Flight limit pacing and round delivery tracking for one peer
 * @class
 */
export class PeerPacing {
  /**
   * Starting flight limit in packets
   */
  private static readonly initialFlight: number = 32

  /**
   * Lowest flight limit in packets
   */
  private static readonly minFlight: number = 16

  /**
   * A round losing more than one part in this many is congested
   */
  private static readonly heavyLoss: number = 3

  /**
   * Packets a round needs before it's judged
   */
  private static readonly roundSample: number = 8

  /**
   * Startup growth over what the last round delivered
   */
  private static readonly startGain: number = 1.5

  /**
   * Growth in bytes per ms that shows more in flight paid off
   */
  private static readonly goodWin: number = 1.1

  /**
   * Most a startup round's trip may rise and still pay
   */
  private static readonly startTrip: number = 1.2

  /**
   * Most a probe's round trip may rise and still pay
   */
  private static readonly probeTrip: number = 1.1

  /**
   * Extra loss share a probe may show and still count as paying
   */
  private static readonly lossSlack: number = 0.05

  /**
   * How far the limit drops to try less
   */
  private static readonly easeGain: number = 0.85

  /**
   * Loss share a cruising path has to show before less in flight is tried
   */
  private static readonly easeLoss: number = 0.005

  /**
   * Share of the usual bytes per ms a round on less has to keep
   */
  private static readonly easeKeep: number = 0.97

  /**
   * Rounds between probes
   */
  private static readonly probeGap: number = 8

  /**
   * How far the limit reaches up to try more
   */
  private static readonly probeGain: number = 1.25

  /**
   * Unacked reliable bytes
   */
  public flightBytes: number

  /**
   * Flight limit in bytes
   */
  public flightLimit: number

  /**
   * Whether the flight limit held a send back this round
   */
  public bound: boolean

  /**
   * Ticks about once a round trip
   */
  public round: number

  /**
   * Maximum packet size in bytes
   */
  private readonly mtu: number

  /**
   * Whether flight pacing is enabled
   */
  private enabled: boolean

  /**
   * Peer round trip tracker
   */
  private readonly rtt: PeerRtt

  /**
   * Set once the path has shown how much it delivers
   */
  private cruising: boolean

  /**
   * Flight limit while cruising, before any probe or drain
   */
  private flightBase: number

  /**
   * Bytes per ms a cruising round usually gets through, or 0
   */
  private usualGood: number

  /**
   * Mean round trip a cruising round usually sees, in ms
   */
  private usualTrip: number

  /**
   * Share of its bytes a cruising round usually loses
   */
  private usualShare: number

  /**
   * Round trip sums by the round each packet went out in
   */
  private readonly roundTrips: Float64Array

  /**
   * How many round trips each of those sums holds
   */
  private readonly roundCounts: Float64Array

  /**
   * How long each of the last four rounds lasted, in ms
   */
  private readonly roundSpans: Float64Array

  /**
   * Flight limit at the end of each of the last four rounds
   */
  private readonly roundLimits: Float64Array

  /**
   * Bytes acked from each of the last four rounds
   */
  private readonly roundAcked: Float64Array

  /**
   * Bytes lost from each of the last four rounds
   */
  private readonly roundLost: Float64Array

  /**
   * Startup rounds in a row that couldn't grow the limit
   */
  private stalledRounds: number

  /**
   * Whether the probe in probedAt is trying less in flight
   */
  private probingDown: boolean

  /**
   * Whether the next probe should try less in flight
   */
  private easeNext: boolean

  /**
   * Bytes per ms the last startup round that paid got through
   */
  private pastGood: number

  /**
   * Mean round trip of that round, in ms
   */
  private pastTrip: number

  /**
   * Flight limit that round ended on
   */
  private pastLimit: number

  /**
   * Round the limit last began reaching up in
   */
  private probedAt: number

  /**
   * Final round of the low-limit drain phase
   */
  private drainUntil: number

  /**
   * Round the limit next reaches up for more
   */
  private probeAt: number

  /**
   * Start timestamp of the current round
   */
  private roundStartedAt: number

  /**
   * First round that can still cut the flight limit
   */
  private judgeFrom: number

  /**
   * Judged rounds in a row with loss and a raised round trip
   */
  private slowRounds: number

  /**
   * Bytes acked since the round began
   */
  private roundLanded: number

  /**
   * Cap on the flight limit during startup
   */
  private reach: number

  /**
   * Fresh pacing state for one peer
   * @param options peer mtu and pacing switch
   * @param rtt round trip estimator
   */
  public constructor(options: PeerOptions, rtt: PeerRtt) {
    this.mtu = options.mtu
    this.enabled = options.pacing
    this.rtt = rtt
    this.flightBytes = 0
    this.flightLimit = options.pacing
      ? PeerPacing.initialFlight * options.mtu
      : Number.POSITIVE_INFINITY
    this.bound = false
    this.cruising = false
    this.flightBase = 0
    this.usualGood = 0
    this.usualTrip = 0
    this.usualShare = 0
    this.roundTrips = new Float64Array(4)
    this.roundCounts = new Float64Array(4)
    this.roundSpans = new Float64Array(4)
    this.roundLimits = new Float64Array(4)
    this.roundAcked = new Float64Array(4)
    this.roundLost = new Float64Array(4)
    this.stalledRounds = 0
    this.probingDown = false
    this.easeNext = false
    this.pastGood = 0
    this.pastTrip = 0
    this.pastLimit = 0
    this.probedAt = -9
    this.drainUntil = 0
    this.probeAt = 0
    this.round = 0
    this.roundStartedAt = Number.NEGATIVE_INFINITY
    this.judgeFrom = 2
    this.slowRounds = 0
    this.roundLanded = 0
    this.reach = Number.POSITIVE_INFINITY
  }

  /**
   * Resets the flight limit after a quiet spell
   */
  public rest(): void {
    if (!this.enabled) return

    this.flightLimit = Math.min(
      this.flightLimit,
      Math.max(PeerPacing.initialFlight * this.mtu, this.flightBase),
    )
  }

  /**
   * Stops limiting what's in flight
   */
  public lift(): void {
    this.enabled = false
    this.cruising = false
    this.flightLimit = Number.POSITIVE_INFINITY
  }

  /**
   * Counts lost bytes against the round they went out in
   * @param round the round
   * @param bytes how many, negative to take them back
   */
  public blame(round: number, bytes: number): void {
    if (this.round - round > 2) return

    const slot = round & 3
    this.roundLost[slot] = (this.roundLost[slot] ?? 0) + bytes
  }

  /**
   * Counts an acked packet for its round
   * @param round the round the packet went out in
   * @param written bytes previously written off as lost
   * @param landed bytes newly acked
   * @param rtt how long its ack took in ms
   * @param now current time in ms
   */
  public credit(
    round: number,
    written: number,
    landed: number,
    rtt: number,
    now: number,
  ): void {
    if (this.round - round > 2) return

    const index = round & 3
    this.roundLost[index] = (this.roundLost[index] ?? 0) - written
    this.roundAcked[index] =
      (this.roundAcked[index] ?? 0) + Math.max(landed, written)
    this.roundTrips[index] = (this.roundTrips[index] ?? 0) + rtt
    this.roundCounts[index] = (this.roundCounts[index] ?? 0) + 1
    if (round !== this.round) return
    if (
      now - this.roundStartedAt >=
      this.rtt.smoothed + 2 * this.rtt.variation
    ) {
      this.turn(now)
    }
  }

  /**
   * Settles acked messages
   * @param size acked bytes
   */
  public land(size: number): void {
    const limit = this.flightLimit
    if (this.cruising) {
      if (this.round === this.probedAt && !this.probingDown) {
        this.flightLimit = Math.min(
          this.flightBase * PeerPacing.probeGain,
          limit + size * (PeerPacing.probeGain - 1),
        )
      }
    } else if (this.flightBytes * 2 >= limit) {
      this.flightLimit = Math.max(limit, Math.min(limit + size, this.reach))
    }

    this.roundLanded += size
    this.flightBytes -= size
  }

  /**
   * Starts a new round and judges the one from two back
   * @param now current time in ms
   */
  private turn(now: number): void {
    const ending = this.round & 3
    const judged = this.round - 2
    this.roundSpans[ending] = now - this.roundStartedAt
    this.roundLimits[ending] = this.flightLimit
    if (this.round > 0) {
      this.reach = Math.max(
        PeerPacing.initialFlight * this.mtu,
        PeerPacing.startGain * this.roundLanded,
      )
    }

    this.round += 1
    this.roundStartedAt = now
    this.roundLanded = 0
    this.roundAcked[this.round & 3] = 0
    this.roundLost[this.round & 3] = 0
    this.roundTrips[this.round & 3] = 0
    this.roundCounts[this.round & 3] = 0

    this.rtt.gauge(now)
    if (!this.enabled) return
    if (judged >= this.judgeFrom) this.judge(judged)
    if (!this.cruising && this.bound) this.sense()
    if (this.cruising) this.steer()
    this.bound = false
  }

  /**
   * Ends startup once delivery stops the limit growing
   */
  private sense(): void {
    this.stalledRounds =
      this.reach <= this.flightLimit ? this.stalledRounds + 1 : 0
    if (this.stalledRounds >= 2) {
      this.settle(this.reach / PeerPacing.startGain)
    }
  }

  /**
   * Leaves startup and holds the flight limit
   * @param base bytes to hold in flight
   */
  private settle(base: number): void {
    this.cruising = true
    this.flightBase = Math.max(PeerPacing.minFlight * this.mtu, base)
    this.usualGood = 0
    this.usualTrip = 0
    this.usualShare = 0
    this.drainUntil = this.round + 2
    this.probeAt = this.drainUntil + 4
    this.easeNext = true
    this.judgeFrom = this.round
  }

  /**
   * Sets the cruising flight limit for this round
   */
  private steer(): void {
    if (this.round >= this.probeAt) {
      this.probedAt = this.round
      this.probeAt = this.round + PeerPacing.probeGap
      this.probingDown = this.easeNext
    }

    const floor = PeerPacing.minFlight * this.mtu
    const base = this.flightBase
    if (this.round < this.drainUntil) {
      this.flightLimit = Math.max(floor, base / 2)
    } else if (this.round > this.probedAt + 1) {
      this.flightLimit = base
    } else if (this.probingDown) {
      this.flightLimit = Math.max(floor, base * PeerPacing.easeGain)
    } else if (this.round > this.probedAt) {
      this.flightLimit = base * PeerPacing.probeGain
    } else {
      this.flightLimit = base
    }
  }

  /**
   * Checks whether more in flight got more through
   * @param judged the round from two back
   * @param good bytes per ms of it that arrived
   * @param trip its mean round trip in ms
   * @param share how much of it was lost, 0 to 1
   */
  private weigh(
    judged: number,
    good: number,
    trip: number,
    share: number,
  ): void {
    if (!this.cruising) {
      this.climb(good, trip, this.roundLimits[judged & 3] ?? 0)
      return
    }

    const since = judged - this.probedAt
    if (judged < this.drainUntil + 2 || since === 0 || since === 2) return
    if (since !== 1) {
      const fresh = this.usualGood === 0
      this.usualGood = fresh ? good : 0.75 * this.usualGood + 0.25 * good
      this.usualTrip = fresh ? trip : 0.75 * this.usualTrip + 0.25 * trip
      this.usualShare = fresh ? share : 0.75 * this.usualShare + 0.25 * share
      return
    }

    if (this.usualGood === 0) return
    if (this.probingDown) {
      this.ease(good)
      return
    }

    const paid =
      good > this.usualGood * PeerPacing.goodWin &&
      trip < this.usualTrip * PeerPacing.probeTrip &&
      share < this.usualShare + PeerPacing.lossSlack
    this.easeNext = !paid
    if (!paid) return

    this.flightBase *= PeerPacing.probeGain
    this.probeAt = this.round
  }

  /**
   * Keeps the lower limit if less in flight got as much through
   * @param good bytes per ms of that round that arrived
   */
  private ease(good: number): void {
    const floor = PeerPacing.minFlight * this.mtu
    const spare =
      this.usualShare > PeerPacing.easeLoss &&
      good >= this.usualGood * PeerPacing.easeKeep &&
      this.flightBase > floor
    this.easeNext = spare
    if (!spare) return

    this.flightBase = Math.max(floor, this.flightBase * PeerPacing.easeGain)
    this.probeAt = this.round + 2
  }

  /**
   * Ends startup at the last limit that paid
   * @param good bytes per ms of the judged round that arrived
   * @param trip its mean round trip in ms
   * @param limit the flight limit it ended on
   */
  private climb(good: number, trip: number, limit: number): void {
    const first = this.pastGood === 0
    if (!first && limit < this.pastLimit * PeerPacing.goodWin) return

    const paid =
      first ||
      (good > this.pastGood * PeerPacing.goodWin &&
        trip < this.pastTrip * PeerPacing.startTrip)
    if (!paid) {
      this.settle(this.pastLimit)
      return
    }

    this.pastGood = good
    this.pastTrip = trip
    this.pastLimit = limit
  }

  /**
   * Judges a finished round
   * @param judged the round from two back
   */
  private judge(judged: number): void {
    const index = judged & 3
    const acked = this.roundAcked[index] ?? 0
    const lost = this.roundLost[index] ?? 0
    const span = this.roundSpans[index] ?? 0
    const count = this.roundCounts[index] ?? 0
    const total = acked + lost
    if (total < PeerPacing.roundSample * this.mtu) return

    if (span > 0 && count > 0) {
      const trip = (this.roundTrips[index] ?? 0) / count
      this.weigh(judged, acked / span, trip, lost / total)
      if (judged < this.judgeFrom) return
    }

    const probed = judged - this.probedAt
    const lossy = lost > 0 && (probed < 0 || probed > 2)
    this.slowRounds = lossy && this.rtt.delayed ? this.slowRounds + 1 : 0
    if (!lossy) return
    if (lost * PeerPacing.heavyLoss <= total && this.slowRounds < 2) return

    const base = this.cruising ? this.flightBase : this.flightLimit
    this.settle(base / 2)
    this.drainUntil = this.round
    this.flightLimit = this.flightBase
    this.slowRounds = 0
  }
}
