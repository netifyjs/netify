import { channel } from 'node:diagnostics_channel'

import type { Cluster } from '../cluster/index.ts'
import type { ServerChannel } from '../tcp/listener/index.ts'
import type { DatagramChannel } from '../udp/channel/index.ts'
import type {
  Gateway,
  ShardLink,
  ShardRouter,
  ShardSlots,
} from '../shard/index.ts'
import type { WorkerGroup, WorkerPool } from '../worker/index.ts'

/**
 * Tells tools about servers and everything that spreads them out
 * @class
 */
export class News {
  /**
   * The one everything reports to
   */
  public static readonly shared: News = new News()

  /**
   * Hears about servers
   */
  private readonly listeners: ReturnType<typeof channel>

  /**
   * Hears about clusters
   */
  private readonly clusters: ReturnType<typeof channel>

  /**
   * Hears about links between shards
   */
  private readonly links: ReturnType<typeof channel>

  /**
   * Hears about slot tables
   */
  private readonly tables: ReturnType<typeof channel>

  /**
   * Hears about gateways
   */
  private readonly gateways: ReturnType<typeof channel>

  /**
   * Hears about routers
   */
  private readonly routers: ReturnType<typeof channel>

  /**
   * Hears about pools of worker threads
   */
  private readonly pools: ReturnType<typeof channel>

  /**
   * Hears about servers spread over threads
   */
  private readonly groups: ReturnType<typeof channel>

  /**
   * Opens the channels
   */
  private constructor() {
    this.listeners = channel('netifyjs:listener')
    this.clusters = channel('netifyjs:cluster')
    this.links = channel('netifyjs:link')
    this.tables = channel('netifyjs:slots')
    this.gateways = channel('netifyjs:gateway')
    this.routers = channel('netifyjs:router')
    this.pools = channel('netifyjs:pool')
    this.groups = channel('netifyjs:group')
  }

  /**
   * Tells everyone about a server
   * @param server the server
   */
  public listener(server: ServerChannel | DatagramChannel): void {
    if (this.listeners.hasSubscribers) this.listeners.publish(server)
  }

  /**
   * Tells everyone about a cluster
   * @param cluster the cluster
   */
  public cluster(cluster: Cluster): void {
    if (this.clusters.hasSubscribers) this.clusters.publish(cluster)
  }

  /**
   * Tells everyone about an open link
   * @param link the link
   */
  public link(link: ShardLink): void {
    if (this.links.hasSubscribers) this.links.publish(link)
  }

  /**
   * Tells everyone about a slot table
   * @param slots the table
   */
  public slots(slots: ShardSlots): void {
    if (this.tables.hasSubscribers) this.tables.publish(slots)
  }

  /**
   * Tells everyone about a gateway
   * @param gateway the gateway
   */
  public gateway(gateway: Gateway): void {
    if (this.gateways.hasSubscribers) this.gateways.publish(gateway)
  }

  /**
   * Tells everyone about a router
   * @param router the router
   */
  public router(router: ShardRouter): void {
    if (this.routers.hasSubscribers) this.routers.publish(router)
  }

  /**
   * Tells everyone about a pool
   * @param pool the pool
   */
  public pool<I, O>(pool: WorkerPool<I, O>): void {
    if (this.pools.hasSubscribers) this.pools.publish(pool)
  }

  /**
   * Tells everyone about a group
   * @param group the group
   */
  public group(group: WorkerGroup): void {
    if (this.groups.hasSubscribers) this.groups.publish(group)
  }
}
