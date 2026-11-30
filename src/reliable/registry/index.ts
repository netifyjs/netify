import type { PacketAddress } from '../../datagram/packet/index.ts'
import type { ReliablePeer } from '../peer/index.ts'

/**
 * Peers by address, looked up without building a string per packet
 * @class
 */
export class PeerRegistry {
  /**
   * Ports by host, then peers by port
   */
  private readonly hosts: Map<string, Map<number, ReliablePeer>>

  /**
   * Every peer, for walking them all
   */
  private readonly all: Set<ReliablePeer>

  /**
   * The last peer found, packets tend to come in runs
   */
  private last: ReliablePeer | null

  /**
   * Starts empty
   */
  public constructor() {
    this.hosts = new Map<string, Map<number, ReliablePeer>>()
    this.all = new Set<ReliablePeer>()
    this.last = null
  }

  /**
   * How many peers there are
   */
  public get size(): number {
    return this.all.size
  }

  /**
   * Every peer
   */
  public get peers(): ReadonlySet<ReliablePeer> {
    return this.all
  }

  /**
   * The peer at an address, or undefined
   * @param address host and port
   */
  public find(address: PacketAddress): ReliablePeer | undefined {
    const last = this.last
    if (
      last !== null &&
      last.address.port === address.port &&
      last.address.hostname === address.hostname
    ) {
      return last
    }

    const peer = this.hosts.get(address.hostname)?.get(address.port)
    if (peer !== undefined) this.last = peer
    return peer
  }

  /**
   * Adds a peer, replacing any at the same address
   * @param peer the peer
   */
  public add(peer: ReliablePeer): void {
    const { hostname, port } = peer.address
    let ports = this.hosts.get(hostname)
    if (ports === undefined) {
      ports = new Map<number, ReliablePeer>()
      this.hosts.set(hostname, ports)
    }

    const old = ports.get(port)
    if (old !== undefined) this.all.delete(old)
    ports.set(port, peer)
    this.all.add(peer)
    this.last = peer
  }

  /**
   * Removes a peer if it's still the one at its address
   * @param peer the peer
   */
  public remove(peer: ReliablePeer): void {
    this.all.delete(peer)
    if (this.last === peer) this.last = null

    const ports = this.hosts.get(peer.address.hostname)
    if (ports?.get(peer.address.port) !== peer) return
    ports.delete(peer.address.port)
    if (ports.size === 0) this.hosts.delete(peer.address.hostname)
  }

  /**
   * Forgets everyone
   */
  public clear(): void {
    this.hosts.clear()
    this.all.clear()
    this.last = null
  }
}
