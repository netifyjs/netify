import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import {
  ShardLink,
  type ShardLinkOptions,
  type ShardPeer,
} from '../../../src/shard/index.ts'
import { MemoryLogger } from '../logger/index.ts'
import type { Roster } from '../roster/index.ts'

/**
 * A few shards in one process, talking over sockets in a temporary folder
 * @class
 */
export class LocalShards {
  /**
   * Folder the sockets live in
   */
  private readonly folder: string

  /**
   * Socket of each shard
   */
  public readonly peers: readonly ShardPeer[]

  /**
   * Links to close at the end
   */
  private readonly links: Set<ShardLink>

  /**
   * @param count how many shards there are
   */
  public constructor(count: number) {
    this.folder = mkdtempSync(join(tmpdir(), 'netify-shards-'))
    this.peers = Array.from(
      { length: count },
      (_: unknown, id: number): ShardPeer => ({
        unix: join(this.folder, `${String(id)}.sock`),
      }),
    )
    this.links = new Set<ShardLink>()
  }

  /**
   * Opens one shard
   * @param id which one
   * @param options anything besides the peers
   */
  public async open(
    id: number,
    options: ShardLinkOptions = {},
  ): Promise<ShardLink> {
    const link = await ShardLink.open({
      id,
      peers: this.peers,
      logger: new MemoryLogger(),
      ...options,
    })
    this.links.add(link)
    return link
  }

  /**
   * Opens one shard that finds the others through a list
   * @param id which one
   * @param roster the members it sees
   * @param options anything besides the discovery
   */
  public async join(
    id: number,
    roster: Roster,
    options: ShardLinkOptions = {},
  ): Promise<ShardLink> {
    const address = this.peers[id]
    if (address === undefined) throw new Error('Shard is missing')

    const link = await ShardLink.open({
      id,
      discovery: roster,
      address,
      secret: 'forest',
      refresh: 20,
      logger: new MemoryLogger(),
      ...options,
    })
    this.links.add(link)
    return link
  }

  /**
   * Opens every shard
   * @param options anything besides the peers
   */
  public openAll(options: ShardLinkOptions = {}): Promise<ShardLink[]> {
    return Promise.all(
      this.peers.map((_: ShardPeer, id: number): Promise<ShardLink> =>
        this.open(id, options),
      ),
    )
  }

  /**
   * Closes every link and clears the folder
   */
  public async close(): Promise<void> {
    await Promise.all(
      [...this.links].map((link: ShardLink): Promise<void> => link.close()),
    )
    rmSync(this.folder, { recursive: true, force: true })
  }

  /**
   * Waits for something to come true, or gives up
   * @param done what to wait for
   * @param limit milliseconds to wait at most
   */
  public static async until(
    done: () => boolean,
    limit = 5000,
  ): Promise<boolean> {
    const deadline = performance.now() + limit
    while (!done() && performance.now() < deadline) await Bun.sleep(5)

    return done()
  }
}
