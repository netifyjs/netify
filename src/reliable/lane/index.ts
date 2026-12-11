import { isNewer } from '../packet/index.ts'

/**
 * How messages on a lane get delivered
 */
export type Delivery =
  | 'reliable-ordered'
  | 'reliable-unordered'
  | 'unreliable-sequenced'
  | 'unreliable'

/**
 * Settings for one lane
 */
export type LaneOptions = {
  /**
   * Delivery guarantee for everything sent on this lane
   */
  readonly delivery: Delivery

  /**
   * Queue cap override in bytes for this lane
   */
  readonly maxQueuedBytes?: number

  /**
   * Resend cap override for this lane
   */
  readonly maxResends?: number

  /**
   * Outgoing packing priority, higher values pack first, 0 by default
   */
  readonly priority?: number
}

/**
 * A message, or one fragment of one, on its way out
 */
export type Outgoing = {
  /**
   * Which lane it's on
   */
  readonly lane: number

  /**
   * Its id on that lane
   */
  readonly id: number

  /**
   * Fragment position
   */
  readonly index: number

  /**
   * Fragments in the whole message
   */
  readonly count: number

  /**
   * The bytes
   */
  readonly payload: Uint8Array

  /**
   * When it last went out, minus infinity before the first send
   */
  lastSent: number

  /**
   * How many times it's been sent
   */
  sends: number

  /**
   * Whether a packet carrying it was acked
   */
  acked: boolean
}

/**
 * Gets each finished message
 */
export type Deliver = (content: Uint8Array) => void

/**
 * Caps on what a lane holds
 */
export type LaneLimits = {
  /**
   * Ids that can be in flight or held at once
   */
  readonly window: number

  /**
   * Biggest message after joining fragments
   */
  readonly maxMessageSize: number

  /**
   * Most bytes of unfinished messages
   */
  readonly maxHeldBytes: number
}

/**
 * A fragment waiting on the rest
 */
type Piece = {
  /**
   * Position in its message
   */
  readonly index: number

  /**
   * Fragments in the whole message
   */
  readonly count: number

  /**
   * The bytes
   */
  readonly payload: Uint8Array
}

/**
 * Concrete outgoing message slot for monomorphic allocation
 * @class
 */
class OutgoingMessage implements Outgoing {
  /**
   * Which lane it's on
   */
  public lane: number

  /**
   * Its id on that lane
   */
  public id: number

  /**
   * Fragment position
   */
  public index: number

  /**
   * Fragments in the whole message
   */
  public count: number

  /**
   * The bytes
   */
  public payload: Uint8Array

  /**
   * When it last went out, minus infinity before the first send
   */
  public lastSent: number

  /**
   * How many times it's been sent
   */
  public sends: number

  /**
   * Whether a packet carrying it was acked
   */
  public acked: boolean

  /**
   * @param lane which lane it's on
   * @param id its id on that lane
   * @param index fragment position
   * @param count fragments in the whole message
   * @param payload the bytes
   */
  public constructor(
    lane: number,
    id: number,
    index: number,
    count: number,
    payload: Uint8Array,
  ) {
    this.lane = lane
    this.id = id
    this.index = index
    this.count = count
    this.payload = payload
    this.lastSent = Number.NEGATIVE_INFINITY
    this.sends = 0
    this.acked = false
  }
}

/**
 * A partly arrived unordered message
 */
type Group = {
  /**
   * Fragments in the whole message
   */
  readonly count: number

  /**
   * Payloads by fragment position
   */
  readonly pieces: (Uint8Array | undefined)[]

  /**
   * How many have arrived
   */
  received: number

  /**
   * Bytes arrived so far
   */
  bytes: number

  /**
   * Memory accounted toward heldBytes
   */
  cost: number
}

/**
 * One lane's send queue and receive state for one peer
 * @class
 */
export class Lane {
  /**
   * Slots a ring starts with
   */
  private static readonly startSize: number = 16

  /**
   * Bytes each queued message counts for on top of its payload
   */
  public static readonly messageOverhead: number = 64

  /**
   * Used slots at the front of the queue before it's trimmed
   */
  private static readonly trimAfter: number = 1024

  /**
   * Empty payload placeholder for recycled outgoing entries
   */
  private static readonly empty: Uint8Array = new Uint8Array(0)

  /**
   * Maximum pooled outgoing entries kept per lane
   */
  private static readonly poolLimit: number = 1024

  /**
   * Delivery guarantee
   */
  public readonly delivery: Delivery

  /**
   * True for the two reliable modes
   */
  public readonly reliable: boolean

  /**
   * Queue cap override for this lane, or null
   */
  public readonly maxQueuedBytes: number | null

  /**
   * Resend cap override for this lane, or null
   */
  public readonly maxResends: number | null

  /**
   * Packing priority for outgoing datagrams
   */
  public readonly priority: number

  /**
   * Waiting to go out in a power-of-two ring buffer
   */
  private queue: (Outgoing | undefined)[]

  /**
   * Where the oldest waiting message sits in queue
   */
  private first: number

  /**
   * Messages currently waiting in queue
   */
  private waitingCount: number

  /**
   * Unacked messages in a ring by id
   */
  private inFlight: (Outgoing | undefined)[]

  /**
   * Slots of inFlight in use
   */
  private flightCount: number

  /**
   * Bytes sitting in queue and inFlight, overhead included
   */
  public queuedBytes: number

  /**
   * Next id to hand out
   */
  private nextId: number

  /**
   * Ordered lanes, id due for delivery next
   */
  private nextDeliver: number

  /**
   * Ordered lanes, early arrivals in a ring by id
   */
  private held: (Piece | undefined)[]

  /**
   * Ordered lanes, held run from nextDeliver
   */
  private ready: number

  /**
   * Ordered lanes, entries currently stored in held
   */
  private heldCount: number

  /**
   * Recycled outgoing message slots waiting for reuse
   */
  private readonly pool: OutgoingMessage[]

  /**
   * Unordered lanes, arrivals from floor on in a ring by id
   */
  private seen: Uint8Array

  /**
   * Unordered lanes, oldest id that hasn't arrived
   */
  private floor: number

  /**
   * Unordered lanes, unfinished messages by first id
   */
  private readonly groups: Map<number, Group>

  /**
   * Unordered lanes, bytes sitting in groups
   */
  private heldBytes: number

  /**
   * Sequenced lanes, newest id delivered
   */
  private latest: number

  /**
   * Sequenced lanes, whether anything has arrived yet
   */
  private started: boolean

  /**
   * Furthest ahead an id may be before it's treated as junk
   */
  private readonly window: number

  /**
   * Biggest message after joining fragments
   */
  private readonly maxMessageSize: number

  /**
   * Most bytes groups may hold
   */
  private readonly maxHeldBytes: number

  /**
   * Oldest id still waiting for an ack
   */
  private oldest: number

  /**
   * First id of the message oldest belongs to
   */
  private origin: number

  /**
   * Next id to go in flight
   */
  private launched: number

  /**
   * Fresh state for one lane
   * @param options delivery mode
   * @param limits window and memory caps
   */
  public constructor(options: LaneOptions, limits: LaneLimits) {
    this.delivery = options.delivery
    this.reliable =
      options.delivery === 'reliable-ordered' ||
      options.delivery === 'reliable-unordered'
    this.maxQueuedBytes = options.maxQueuedBytes ?? null
    this.maxResends = options.maxResends ?? null
    this.priority = options.priority ?? 0
    this.queue = new Array<Outgoing | undefined>(Lane.startSize).fill(undefined)
    this.first = 0
    this.waitingCount = 0
    const size = this.reliable ? Math.min(Lane.startSize, limits.window) : 1

    this.flightCount = 0
    this.inFlight = new Array<Outgoing | undefined>(Lane.ringSize(size)).fill(
      undefined,
    )
    this.queuedBytes = 0
    this.nextId = 0
    this.nextDeliver = 0
    this.held = new Array<Piece | undefined>(
      options.delivery === 'reliable-ordered' ? Lane.ringSize(size) : 0,
    ).fill(undefined)
    this.ready = 0
    this.heldCount = 0
    this.pool = []
    this.seen = new Uint8Array(
      options.delivery === 'reliable-unordered' ? Lane.ringSize(size) : 0,
    )
    this.floor = 0
    this.groups = new Map<number, Group>()
    this.heldBytes = 0
    this.latest = 0
    this.started = false
    this.window = limits.window
    this.maxMessageSize = limits.maxMessageSize
    this.maxHeldBytes = limits.maxHeldBytes
    this.oldest = 0
    this.origin = 0
    this.launched = 0
  }

  /**
   * Smallest power of two that holds a window
   * @param window ids that can be in flight at once
   */
  private static ringSize(window: number): number {
    let size = 1
    while (size < window) size *= 2

    return size
  }

  /**
   * Copy of a ring with room for an entry further ahead
   * @param ring the ring that ran out
   * @param base id its oldest entry can have
   * @param ahead how far past base the new entry sits
   */
  private static widen<T>(
    ring: readonly (T | undefined)[],
    base: number,
    ahead: number,
  ): (T | undefined)[] {
    const wider = new Array<T | undefined>(Lane.ringSize(ahead + 1)).fill(
      undefined,
    )
    for (let offset = 0; offset < ring.length; offset++) {
      const id = (base + offset) & 0xffff
      wider[id & (wider.length - 1)] = ring[id & (ring.length - 1)]
    }

    return wider
  }

  /**
   * Messages waiting to go out
   */
  public get waiting(): number {
    return this.waitingCount
  }

  /**
   * Oldest message waiting to go out, or undefined
   */
  public peek(): Outgoing | undefined {
    return this.waitingCount === 0 ? undefined : this.queue[this.first]
  }

  /**
   * Takes the oldest waiting message off the queue
   */
  public dequeue(): void {
    if (this.waitingCount === 0) return

    this.queue[this.first] = undefined
    this.first = (this.first + 1) & (this.queue.length - 1)
    this.waitingCount -= 1
  }

  /**
   * Appends a message to the send ring
   * @param message outgoing entry
   */
  private pushQueue(message: Outgoing): void {
    let queue = this.queue
    if (this.waitingCount === queue.length) {
      const grown = new Array<Outgoing | undefined>(queue.length * 2).fill(
        undefined,
      )
      const mask = queue.length - 1
      for (let index = 0; index < this.waitingCount; index++) {
        grown[index] = queue[(this.first + index) & mask]
      }

      this.queue = grown
      this.first = 0
      queue = grown
    }

    queue[(this.first + this.waitingCount) & (queue.length - 1)] = message
    this.waitingCount += 1
  }

  /**
   * Stops counting a message that left for good toward the queued bytes
   * @param message one that went out unreliably or was acked
   */
  public retire(message: Outgoing): void {
    this.queuedBytes -= message.payload.length + Lane.messageOverhead
  }

  /**
   * Messages still waiting on an ack
   */
  public get flights(): number {
    return this.flightCount
  }

  /**
   * Id of the oldest message still waiting for an ack
   */
  public get flightStart(): number {
    return this.oldest
  }

  /**
   * Id one past the newest message in flight
   */
  public get flightEnd(): number {
    return this.launched
  }

  /**
   * Message in flight under an id, or undefined
   * @param id lane id
   */
  public flying(id: number): Outgoing | undefined {
    const message = this.inFlight[id & (this.inFlight.length - 1)]

    return message?.id === id ? message : undefined
  }

  /**
   * Whether another message fits in the send window
   * @param limit congestion window, can be smaller than ours
   */
  public hasRoom(limit: number): boolean {
    const launched = this.launched

    return (
      ((launched - this.oldest) & 0xffff) < limit &&
      ((launched - this.origin) & 0xffff) < this.window
    )
  }

  /**
   * Moves a queued message into flight
   * @param message the next one in the queue
   */
  public launch(message: Outgoing): void {
    if (this.oldest === this.launched) {
      this.oldest = message.id
      this.origin = (message.id - message.index) & 0xffff
    }

    const ahead = (message.id - this.oldest) & 0xffff
    if (ahead >= this.inFlight.length) {
      this.inFlight = Lane.widen<Outgoing>(this.inFlight, this.oldest, ahead)
    }

    this.inFlight[message.id & (this.inFlight.length - 1)] = message
    this.flightCount += 1
    this.launched = (message.id + 1) & 0xffff
  }

  /**
   * Returns a finished outgoing entry to the lane pool
   * @param message outgoing entry no longer referenced anywhere
   */
  public recycle(message: Outgoing): void {
    if (
      !(message instanceof OutgoingMessage) ||
      this.pool.length >= Lane.poolLimit
    ) {
      return
    }

    message.payload = Lane.empty
    this.pool.push(message)
  }

  /**
   * Takes a pooled outgoing slot or builds a fresh one
   * @param lane this lane's number
   * @param id its id on that lane
   * @param index fragment position
   * @param count fragments in the whole message
   * @param payload the bytes
   */
  private acquire(
    lane: number,
    id: number,
    index: number,
    count: number,
    payload: Uint8Array,
  ): OutgoingMessage {
    const pooled = this.pool.pop()
    if (pooled !== undefined) {
      pooled.lane = lane
      pooled.id = id
      pooled.index = index
      pooled.count = count
      pooled.payload = payload
      pooled.lastSent = Number.NEGATIVE_INFINITY
      pooled.sends = 0
      pooled.acked = false
      return pooled
    }

    return new OutgoingMessage(lane, id, index, count, payload)
  }

  /**
   * Queues a single unfragmented message
   * @param lane this lane's number
   * @param payload the message bytes
   */
  public enqueueOne(lane: number, payload: Uint8Array): void {
    this.pushQueue(this.acquire(lane, this.nextId, 0, 1, payload))
    this.nextId = (this.nextId + 1) & 0xffff
    this.queuedBytes += payload.length + Lane.messageOverhead
  }

  /**
   * Queues a message, already cut into fragments if it needed it
   * @param lane this lane's number
   * @param pieces the message, one piece unless it was fragmented
   */
  public enqueue(lane: number, pieces: readonly Uint8Array[]): void {
    const count = pieces.length

    for (let index = 0; index < count; index++) {
      const payload = pieces[index] ?? new Uint8Array(0)
      this.pushQueue(
        this.acquire(
          lane,
          this.nextId,
          count === 1 ? 0 : index,
          count,
          payload,
        ),
      )
      this.nextId = (this.nextId + 1) & 0xffff
      this.queuedBytes += payload.length + Lane.messageOverhead
    }
  }

  /**
   * Drops an acked message, false for a repeat
   * @param message the acked message
   */
  public acknowledge(message: Outgoing): boolean {
    if (message.acked) return false
    message.acked = true

    const mask = this.inFlight.length - 1
    this.inFlight[message.id & mask] = undefined
    this.flightCount -= 1
    this.retire(message)
    if (message.id !== this.oldest) return true

    let head: Outgoing | undefined
    while (this.oldest !== this.launched && head === undefined) {
      this.oldest = (this.oldest + 1) & 0xffff
      head = this.inFlight[this.oldest & mask]
    }

    this.origin = (this.oldest - (head?.index ?? 0)) & 0xffff
    return true
  }

  /**
   * Takes an arrival, false if refused
   * @param id its id on this lane
   * @param index fragment position
   * @param count fragments in the whole message
   * @param payload the bytes, a view into the packet
   * @param deliver gets each message that's ready
   */
  public receive(
    id: number,
    index: number,
    count: number,
    payload: Uint8Array,
    deliver: Deliver,
  ): boolean {
    switch (this.delivery) {
      case 'unreliable':
        deliver(payload)
        return true
      case 'unreliable-sequenced':
        this.sequenced(id, payload, deliver)
        return true
      case 'reliable-unordered':
        return this.unordered(id, index, count, payload, deliver)
      case 'reliable-ordered':
        return this.ordered(id, index, count, payload, deliver)
    }
  }

  /**
   * Keeps only the newest, older arrivals are dropped
   * @param id its id
   * @param payload the bytes
   * @param deliver gets it if it's the newest
   */
  private sequenced(id: number, payload: Uint8Array, deliver: Deliver): void {
    if (this.started && !isNewer(id, this.latest)) return

    this.started = true
    this.latest = id
    deliver(payload)
  }

  /**
   * Delivers each message once, as soon as it's whole
   * @param id its id
   * @param index fragment position
   * @param count fragments in the whole message
   * @param payload the bytes
   * @param deliver gets the whole message
   */
  private unordered(
    id: number,
    index: number,
    count: number,
    payload: Uint8Array,
    deliver: Deliver,
  ): boolean {
    const ahead = (id - this.floor) & 0xffff
    if (ahead >= 0x8000) return true
    if (ahead >= this.window) return false
    if (ahead >= this.seen.length) this.widenSeen(ahead)
    else if (this.seen[id & (this.seen.length - 1)] === 1) return true

    if (count === 1) {
      this.mark(id)
      deliver(payload)
      return true
    }

    if (payload.length === 0) return false

    const base = (id - index) & 0xffff
    const behind = (this.floor - base) & 0xffff
    const existing = this.groups.get(base)
    if (behind >= this.window && behind < 0x8000) {
      if (existing !== undefined) {
        this.groups.delete(base)
        this.heldBytes -= existing.cost
      }

      return false
    }

    const fresh = existing === undefined
    if (fresh && this.groups.size >= this.window) {
      this.pruneGroups()
      if (this.groups.size >= this.window) return false
    }

    const group = existing ?? Lane.group(count)

    const baseCost = fresh ? Lane.messageOverhead + count * 8 : 0
    const pieceCost = payload.length + Lane.messageOverhead
    const cost = baseCost + pieceCost
    if (!this.fits(group, index, count, payload.length, cost)) {
      if (this.heldBytes + cost <= this.maxHeldBytes) return false

      this.pruneGroups()
      if (!this.fits(group, index, count, payload.length, cost)) return false
    }

    group.pieces[index] = payload.slice()
    group.received += 1
    group.bytes += payload.length
    group.cost += cost
    this.heldBytes += cost
    if (group.received < count) {
      if (fresh) this.groups.set(base, group)
      this.mark(id)
      return true
    }

    this.groups.delete(base)
    this.heldBytes -= group.cost
    this.mark(id)
    deliver(Lane.concat(group))
    return true
  }

  /**
   * Drops incomplete unordered groups whose ids fell behind the receive window
   */
  private pruneGroups(): void {
    for (const [base, group] of this.groups) {
      const behind = (this.floor - base) & 0xffff
      if (behind >= this.window && behind < 0x8000) {
        this.groups.delete(base)
        this.heldBytes -= group.cost
      }
    }
  }

  /**
   * An empty group
   * @param count fragments in the whole message
   */
  private static group(count: number): Group {
    return {
      count,
      pieces: new Array<Uint8Array | undefined>(count),
      received: 0,
      bytes: 0,
      cost: 0,
    }
  }

  /**
   * Whether a fragment fits its group
   * @param group the message it claims to be part of
   * @param index fragment position
   * @param count fragments it says the message has
   * @param size bytes it carries
   * @param cost memory overhead plus bytes
   */
  private fits(
    group: Group,
    index: number,
    count: number,
    size: number,
    cost: number,
  ): boolean {
    if (group.count !== count || group.pieces[index] !== undefined) return false
    if (group.bytes + size > this.maxMessageSize) return false

    return this.heldBytes + cost <= this.maxHeldBytes
  }

  /**
   * Marks an id arrived and moves floor up
   * @param id its id
   */
  private mark(id: number): void {
    const seen = this.seen
    const mask = seen.length - 1
    seen[id & mask] = 1

    let floor = this.floor
    const hasGroups = this.groups.size > 0
    while (seen[floor & mask] === 1) {
      seen[floor & mask] = 0
      floor = (floor + 1) & 0xffff
      if (hasGroups && this.groups.size > 0) {
        const expired = (floor - this.window - 1) & 0xffff
        const stale = this.groups.get(expired)
        if (stale !== undefined) {
          this.groups.delete(expired)
          this.heldBytes -= stale.cost
        }
      }
    }

    this.floor = floor
  }

  /**
   * Makes room in seen for an arrival further ahead
   * @param ahead how far past floor it sits
   */
  private widenSeen(ahead: number): void {
    const seen = this.seen
    const wider = new Uint8Array(Lane.ringSize(ahead + 1))
    for (let offset = 0; offset < seen.length; offset++) {
      const id = (this.floor + offset) & 0xffff
      wider[id & (wider.length - 1)] = seen[id & (seen.length - 1)] ?? 0
    }

    this.seen = wider
  }

  /**
   * Delivers arrivals in order
   * @param id its id
   * @param index fragment position
   * @param count fragments in the whole message
   * @param payload the bytes
   * @param deliver gets each message in order
   */
  private ordered(
    id: number,
    index: number,
    count: number,
    payload: Uint8Array,
    deliver: Deliver,
  ): boolean {
    if (payload.length > this.maxMessageSize) return false

    const ahead = (id - this.nextDeliver) & 0xffff
    if (ahead >= 0x8000) return true
    if (ahead >= this.window) return false
    if (ahead >= this.held.length) {
      this.held = Lane.widen<Piece>(this.held, this.nextDeliver, ahead)
    } else if (this.held[id & (this.held.length - 1)] !== undefined) {
      return true
    }

    if (ahead === 0 && count === 1 && index === 0) {
      deliver(payload)
      this.nextDeliver = (this.nextDeliver + 1) & 0xffff
      if (this.heldCount > 0) this.release(deliver)
      return true
    }

    if (this.heldBytes + payload.length > this.maxHeldBytes) return false

    const slot = id & (this.held.length - 1)
    this.held[slot] = { index, count, payload: payload.slice() }
    this.heldBytes += payload.length
    this.heldCount += 1
    if (ahead !== this.ready) return true

    this.release(deliver)
    return true
  }

  /**
   * Delivers whatever's ready, in order
   * @param deliver gets each message in order
   */
  private release(deliver: Deliver): void {
    const held = this.held
    const mask = held.length - 1
    let ready = this.ready
    while (
      ready <= mask &&
      held[(this.nextDeliver + ready) & mask] !== undefined
    ) {
      ready += 1
    }

    while (ready > 0) {
      const first = this.nextDeliver
      const head = held[first & mask]
      if (head === undefined) break
      if (head.index !== 0) {
        held[first & mask] = undefined
        this.heldCount -= 1
        this.heldBytes -= head.payload.length
        this.nextDeliver = (first + 1) & 0xffff
        ready -= 1
        continue
      }

      if (head.count > ready) break
      if (head.count === 1) {
        held[first & mask] = undefined
        this.heldCount -= 1
        this.heldBytes -= head.payload.length
        this.nextDeliver = (first + 1) & 0xffff
        ready -= 1
        deliver(head.payload)
        continue
      }

      const pieces: Piece[] = []
      let total = 0
      let valid = true
      for (let offset = 0; offset < head.count; offset++) {
        const piece = held[(first + offset) & mask]
        if (piece?.index !== offset || piece.count !== head.count) {
          valid = false
          break
        }

        total += piece.payload.length
        pieces.push(piece)
      }

      if (!valid) {
        held[first & mask] = undefined
        this.heldCount -= 1
        this.heldBytes -= head.payload.length
        this.nextDeliver = (first + 1) & 0xffff
        ready -= 1
        continue
      }

      for (let offset = 0; offset < head.count; offset++) {
        held[(first + offset) & mask] = undefined
      }

      this.heldCount -= head.count
      this.heldBytes -= total
      this.nextDeliver = (first + head.count) & 0xffff
      ready -= head.count
      if (total <= this.maxMessageSize) deliver(Lane.join(pieces))
    }

    this.ready = ready
  }

  /**
   * Glues a finished group together
   * @param group every fragment of one message
   */
  private static concat(group: Group): Uint8Array {
    const whole = new Uint8Array(group.bytes)
    let offset = 0
    for (const piece of group.pieces) {
      if (piece === undefined) continue
      whole.set(piece, offset)
      offset += piece.length
    }

    return whole
  }

  /**
   * Glues fragments back together in order
   * @param pieces every fragment of one message, sorted
   */
  private static join(pieces: readonly Piece[]): Uint8Array {
    let size = 0
    for (const piece of pieces) size += piece.payload.length

    const whole = new Uint8Array(size)
    let offset = 0
    for (const piece of pieces) {
      whole.set(piece.payload, offset)
      offset += piece.payload.length
    }

    return whole
  }
}
