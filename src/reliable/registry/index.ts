import type { PacketAddress } from '../../udp/packet/index.ts'
import type { PeerEngine, ReliablePeer } from '../peer/index.ts'
import { SubnetTally } from '../subnet/index.ts'

/**
 * Peers by address, looked up without building a string per packet
 * @class
 */
export class PeerRegistry {
  /**
   * Ports by host, then peers by port
   */
  private readonly hosts: Map<string, Map<number, PeerEngine>>

  /**
   * Every peer, for walking them all
   */
  private readonly all: Set<PeerEngine>

  /**
   * The same peers as users see them
   */
  private readonly known: Set<ReliablePeer>

  /**
   * Peer counts by host, or by /64 for IPv6
   */
  private readonly subnets: SubnetTally

  /**
   * The last peer found, packets tend to come in runs
   */
  private last: PeerEngine | null

  /**
   * Starts empty
   */
  public constructor() {
    this.hosts = new Map<string, Map<number, PeerEngine>>()
    this.all = new Set<PeerEngine>()
    this.known = new Set<ReliablePeer>()
    this.subnets = new SubnetTally()
    this.last = null
  }

  /**
   * How many peers there are
   */
  public get size(): number {
    return this.all.size
  }

  /**
   * Everyone known, as users see them
   */
  public get peers(): ReadonlySet<ReliablePeer> {
    return this.known
  }

  /**
   * Everyone known, for the handler
   */
  public get engines(): ReadonlySet<PeerEngine> {
    return this.all
  }

  /**
   * The peer at an address, or undefined
   * @param address host and port
   */
  public find(address: PacketAddress): PeerEngine | undefined {
    const last = this.last
    if (
      last !== null &&
      last.address.port === address.port &&
      last.address.hostname === address.hostname
    ) {
      return last
    }

    const engine = this.hosts.get(address.hostname)?.get(address.port)
    if (engine !== undefined) this.last = engine
    return engine
  }

  /**
   * Peers on the same host as an address, or in its /64 for IPv6
   * @param address host and port
   */
  public near(address: PacketAddress): number {
    return this.subnets.count(address.hostname)
  }

  /**
   * Adds a peer, replacing any at the same address
   * @param engine the peer
   */
  public add(engine: PeerEngine): void {
    const { hostname, port } = engine.address
    let ports = this.hosts.get(hostname)
    if (ports === undefined) {
      ports = new Map<number, PeerEngine>()
      this.hosts.set(hostname, ports)
    }

    const old = ports.get(port)
    if (old !== undefined) this.forget(old)
    ports.set(port, engine)
    if (!this.all.has(engine)) this.subnets.add(hostname, 1)
    this.all.add(engine)
    this.known.add(engine.peer)
    this.last = engine
  }

  /**
   * Removes a peer if it's still the one at its address
   * @param engine the peer
   */
  public remove(engine: PeerEngine): void {
    this.forget(engine)
    if (this.last === engine) this.last = null

    const ports = this.hosts.get(engine.address.hostname)
    if (ports?.get(engine.address.port) !== engine) return
    ports.delete(engine.address.port)
    if (ports.size === 0) this.hosts.delete(engine.address.hostname)
  }

  /**
   * Forgets everyone
   */
  public clear(): void {
    this.hosts.clear()
    this.all.clear()
    this.known.clear()
    this.subnets.clear()
    this.last = null
  }

  /**
   * Drops a peer from the walk and its subnet's count
   * @param engine the peer
   */
  private forget(engine: PeerEngine): void {
    if (!this.all.delete(engine)) return

    this.known.delete(engine.peer)
    this.subnets.add(engine.address.hostname, -1)
  }
}
