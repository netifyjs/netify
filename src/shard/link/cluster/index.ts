import type { Logger } from '../../../logger/index.ts'
import type { RuntimeTimeout } from '../../../runtime/types/index.ts'
import type { ShardMessage } from '../../envelope/index.ts'
import type { Discovery, ShardMember, ShardPeer } from '../../member/index.ts'
import type { ShardFence } from '../fence/index.ts'
import type { ShardMembership } from '../membership/index.ts'
import { LinkRpc } from '../rpc/index.ts'
import { PeerTransport } from '../transport/index.ts'

/**
 * Messages for a shard discovery hasn't listed yet
 */
type Stranger = {
  /**
   * What's waiting
   */
  readonly messages: ShardMessage[]

  /**
   * Gives up on them
   */
  readonly timer: RuntimeTimeout
}

/**
 * Reconciles cluster membership, discovery polling, fencing and unlisted peer queues
 * @class
 */
export class LinkDiscovery {
  /**
   * This shard
   */
  private readonly id: number

  /**
   * Names this process, new on every start
   */
  private readonly instance: string

  /**
   * Finds shards as they come and go, or null for a fixed list
   */
  private readonly discovery: Discovery | null

  /**
   * Milliseconds between discovery checks
   */
  private readonly refreshEvery: number

  /**
   * Request timeout in milliseconds
   */
  private readonly timeout: number

  /**
   * Hears about discovery failures and fencing
   */
  private readonly logger: Logger

  /**
   * Checks whether the link is closed
   */
  private readonly isClosed: () => boolean

  /**
   * Drops the connection to a shard that left or moved
   */
  private readonly onDisconnect: (shard: number) => void

  /**
   * Re-queues buffered messages once a shard joins
   */
  private readonly onPost: (message: ShardMessage) => boolean

  /**
   * Drops messages held for a shard that never joined
   */
  private readonly onShed: (message: ShardMessage, reason: string) => void

  /**
   * Every shard's address by id, this one included
   */
  private readonly peers: Map<number, ShardPeer>

  /**
   * Ids of every shard in order, this one included
   */
  private roster: readonly number[]

  /**
   * Runs discovery checks, or null
   */
  private poller: RuntimeTimeout | null

  /**
   * Whether a discovery check is running
   */
  private reading: boolean

  /**
   * Whether discovery has listed this shard yet
   */
  private confirmed: boolean

  /**
   * Set once this shard lost its place
   */
  private fenced: boolean

  /**
   * Told about each shard that joins
   */
  private readonly joiners: Set<ShardMembership>

  /**
   * Messages for shards discovery hasn't listed yet
   */
  private readonly strangers: Map<number, Stranger>

  /**
   * Told about each shard that leaves
   */
  private readonly leavers: Set<ShardMembership>

  /**
   * Told if this shard loses its place
   */
  private readonly fences: Set<ShardFence>

  /**
   * @param id this shard
   * @param instance unique process identifier
   * @param discovery cluster discovery adapter, or null
   * @param initialPeers static or initial address entries
   * @param refreshEvery milliseconds between discovery polls
   * @param timeout milliseconds to hold messages for unlisted shards
   * @param logger hears about discovery failures and fencing
   * @param isClosed checks whether the link closed
   * @param onDisconnect drops connections for departed or moved shards
   * @param onPost flushes queued stranger messages
   * @param onShed drops expired stranger messages
   */
  public constructor(
    id: number,
    instance: string,
    discovery: Discovery | null,
    initialPeers: Map<number, ShardPeer>,
    refreshEvery: number,
    timeout: number,
    logger: Logger,
    isClosed: () => boolean,
    onDisconnect: (shard: number) => void,
    onPost: (message: ShardMessage) => boolean,
    onShed: (message: ShardMessage, reason: string) => void,
  ) {
    this.id = id
    this.instance = instance
    this.discovery = discovery
    this.peers = initialPeers
    this.roster = LinkDiscovery.sorted(this.peers.keys(), id)
    this.refreshEvery = refreshEvery
    this.timeout = timeout
    this.logger = logger
    this.isClosed = isClosed
    this.onDisconnect = onDisconnect
    this.onPost = onPost
    this.onShed = onShed
    this.poller = null
    this.reading = false
    this.confirmed = false
    this.fenced = false
    this.joiners = new Set<ShardMembership>()
    this.strangers = new Map<number, Stranger>()
    this.leavers = new Set<ShardMembership>()
    this.fences = new Set<ShardFence>()
  }

  /**
   * Ids of every shard in order, this one included
   */
  public get members(): readonly number[] {
    return this.roster
  }

  /**
   * How many shards there are right now, this one included
   */
  public get count(): number {
    return this.roster.length
  }

  /**
   * Number of known peer address entries
   */
  public get peerCount(): number {
    return this.peers.size
  }

  /**
   * Whether shards come and go through discovery
   */
  public get isDynamic(): boolean {
    return this.discovery !== null
  }

  /**
   * Milliseconds a shard that left may still serve, 0 without discovery
   */
  public get grace(): number {
    return this.discovery?.grace ?? 0
  }

  /**
   * Whether this shard lost its place in the cluster
   */
  public get isFenced(): boolean {
    return this.fenced
  }

  /**
   * Whether a shard is part of the cluster
   * @param shard the id
   */
  public has(shard: number): boolean {
    return this.peers.has(shard) || shard === this.id
  }

  /**
   * Whether a shard has an address recorded
   * @param shard the id
   */
  public hasAddress(shard: number): boolean {
    return this.peers.has(shard)
  }

  /**
   * Recorded address for a shard, or undefined
   * @param shard the id
   */
  public addressOf(shard: number): ShardPeer | undefined {
    return this.peers.get(shard)
  }

  /**
   * Every recorded peer address
   */
  public addresses(): IterableIterator<ShardPeer> {
    return this.peers.values()
  }

  /**
   * Calls back for each shard that joins
   * @param listener told the new id
   */
  public onJoin(listener: ShardMembership): void {
    this.joiners.add(listener)
  }

  /**
   * Stops calling a join listener
   * @param listener one given to onJoin
   */
  public offJoin(listener: ShardMembership): void {
    this.joiners.delete(listener)
  }

  /**
   * Calls back for each shard that leaves
   * @param listener told the id that left
   */
  public onLeave(listener: ShardMembership): void {
    this.leavers.add(listener)
  }

  /**
   * Stops calling a leave listener
   * @param listener one given to onLeave
   */
  public offLeave(listener: ShardMembership): void {
    this.leavers.delete(listener)
  }

  /**
   * Calls back if this shard loses its place and must stop serving
   * @param listener told once
   */
  public onFence(listener: ShardFence): void {
    this.fences.add(listener)
  }

  /**
   * Stops calling a fence listener
   * @param listener one given to onFence
   */
  public offFence(listener: ShardFence): void {
    this.fences.delete(listener)
  }

  /**
   * Reads the cluster once and keeps checking it
   */
  public async start(): Promise<void> {
    if (this.discovery === null) return

    this.apply(await this.discovery.members())
    this.poller = setInterval((): void => {
      this.tick()
    }, this.refreshEvery)
    this.poller.unref()
  }

  /**
   * Keeps a message for a shard discovery hasn't listed yet, true if kept
   * @param message the message
   */
  public hold(message: ShardMessage): boolean {
    const shard = message.to
    if (this.discovery === null || this.isClosed() || this.peers.has(shard)) {
      return false
    }

    const known = this.strangers.get(shard)
    if (known !== undefined) {
      if (known.messages.length >= PeerTransport.dialLimit) return false

      known.messages.push(message)
      return true
    }

    if (this.strangers.size >= 256) return false

    const timer = setTimeout((): void => {
      const gone = this.strangers.get(shard)
      this.strangers.delete(shard)
      for (const late of gone?.messages ?? []) {
        this.onShed(late, LinkRpc.down)
      }
    }, this.timeout)
    timer.unref()
    this.strangers.set(shard, { messages: [message], timer })
    this.tick()
    return true
  }

  /**
   * Stops discovery polling and sheds any held stranger messages
   */
  public stop(): void {
    if (this.poller !== null) clearInterval(this.poller)
    this.poller = null
    for (const [shard, kept] of [...this.strangers]) {
      clearTimeout(kept.timer)
      this.strangers.delete(shard)
      for (const message of kept.messages) {
        this.onShed(message, 'Link is closed')
      }
    }
  }

  /**
   * Leaves the discovery backend
   */
  public async leave(): Promise<void> {
    await this.discovery?.leave().catch((err: unknown): void => {
      this.logger.warn({ err }, 'Shard could not leave')
    })
  }

  /**
   * Checks the fence and starts a discovery read if none is running
   */
  private tick(): void {
    this.guard()
    if (this.reading || this.fenced || this.isClosed()) return

    this.reading = true
    void this.refresh().finally((): void => {
      this.reading = false
    })
  }

  /**
   * Reads the cluster and applies what changed
   */
  private async refresh(): Promise<void> {
    const discovery = this.discovery
    if (discovery === null) return

    let members: readonly ShardMember[]
    try {
      members = await discovery.members()
    } catch (err) {
      this.logger.warn({ err }, 'Shard discovery failed')
      return
    }

    if (!this.isClosed() && !this.fenced) this.apply(members)
    this.guard()
  }

  /**
   * Fences this shard once its place can no longer be vouched for
   */
  private guard(): void {
    const discovery = this.discovery
    if (discovery === null || this.fenced || !this.confirmed) return
    if (performance.now() < discovery.safeUntil()) return

    this.fence()
  }

  /**
   * Brings the peers in line with a discovery read
   * @param members every shard listed
   */
  private apply(members: readonly ShardMember[]): void {
    const listed = new Map<number, ShardPeer>()
    let present = false
    for (const member of members) {
      if (member.id !== this.id) {
        listed.set(member.id, member.address)
        continue
      }

      if (member.instance !== null && member.instance !== this.instance) {
        this.fence()
        return
      }

      present = true
    }

    if (present) this.confirmed = true
    else if (this.confirmed) {
      this.fence()
      return
    }

    const joined: number[] = []
    const left: number[] = []
    for (const shard of [...this.peers.keys()]) {
      if (shard !== this.id && !listed.has(shard)) {
        this.peers.delete(shard)
        left.push(shard)
      }
    }

    for (const [shard, address] of listed) {
      const known = this.peers.get(shard)
      this.peers.set(shard, address)
      if (known === undefined) joined.push(shard)
      else if (!LinkDiscovery.same(known, address)) this.onDisconnect(shard)
    }

    if (joined.length === 0 && left.length === 0) return

    this.roster = LinkDiscovery.sorted(this.peers.keys(), this.id)
    for (const shard of left) this.onDisconnect(shard)
    for (const shard of left) {
      for (const listener of [...this.leavers]) listener(shard)
    }

    for (const shard of joined) {
      this.welcome(shard)
      for (const listener of [...this.joiners]) listener(shard)
    }
  }

  /**
   * Sends what was kept for a shard that just joined
   * @param shard the new member
   */
  private welcome(shard: number): void {
    const kept = this.strangers.get(shard)
    if (kept === undefined) return

    clearTimeout(kept.timer)
    this.strangers.delete(shard)
    for (const message of kept.messages) this.onPost(message)
  }

  /**
   * Gives up this shard's place for good
   */
  private fence(): void {
    if (this.fenced) return

    this.fenced = true
    if (this.poller !== null) clearInterval(this.poller)
    this.poller = null
    this.logger.warn({ shard: this.id }, 'Shard lost its place')
    for (const listener of [...this.fences]) listener()
  }

  /**
   * Ids in order with this one among them
   * @param ids every other id
   * @param self this shard
   */
  private static sorted(ids: Iterable<number>, self: number): number[] {
    const all = new Set<number>(ids)
    all.add(self)

    return [...all].sort((left: number, right: number): number => left - right)
  }

  /**
   * Whether two addresses are the same place
   * @param left one address
   * @param right the other
   */
  private static same(left: ShardPeer, right: ShardPeer): boolean {
    if ('unix' in left || 'unix' in right) {
      return 'unix' in left && 'unix' in right && left.unix === right.unix
    }

    return left.hostname === right.hostname && left.port === right.port
  }
}
