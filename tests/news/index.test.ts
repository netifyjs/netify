import { afterEach, expect, test } from 'bun:test'
import {
  copyFileSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
} from 'node:fs'
import { subscribe, unsubscribe } from 'node:diagnostics_channel'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { Cluster } from '../../src/cluster/index.ts'
import { RuntimePreload } from '../../src/runtime/preload/index.ts'
import {
  Gateway,
  ShardRouter,
  ShardSlots,
  type ShardConnection,
  type SlotMover,
} from '../../src/shard/index.ts'
import { WorkerGroup, WorkerPool } from '../../src/worker/index.ts'
import { LocalShards } from '../fixtures/shards/index.ts'

/**
 * Has nothing to move
 * @class
 */
class StillMover implements SlotMover {
  /**
   * Nothing to pack
   */
  public pack(): Uint8Array | null {
    return null
  }

  /**
   * Nothing to unpack
   */
  public unpack(): void {
    return
  }

  /**
   * Nothing to let go of
   */
  public release(): void {
    return
  }

  /**
   * Nothing to take back
   */
  public restore(): void {
    return
  }

  /**
   * Nothing to drop
   */
  public drop(): void {
    return
  }

  /**
   * Weighs nothing
   */
  public weight(): number {
    return 0
  }
}

const cleanups: (() => unknown)[] = []

afterEach(async (): Promise<void> => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup()
})

/**
 * Keeps whatever is announced on a channel
 * @param name the channel
 */
const listen = (name: string): unknown[] => {
  const heard: unknown[] = []
  const keep = (value: unknown): void => {
    heard.push(value)
  }

  subscribe(name, keep)
  cleanups.push((): boolean => unsubscribe(name, keep))
  return heard
}

/**
 * Path of a fixture
 * @param name its folder
 */
const fixture = (name: string): string =>
  join(import.meta.dirname, `../fixtures/${name}/index.ts`)

test('announces links, slots, routers, gateways, pools, groups and clusters', async (): Promise<void> => {
  const names = ['link', 'slots', 'router', 'gateway', 'pool', 'group']
  const [links, tables, routers, gateways, pools, groups] = names.map(
    (name: string): unknown[] => listen(`netifyjs:${name}`),
  )

  const clusters = listen('netifyjs:cluster')

  const shards = new LocalShards(2)
  cleanups.push((): Promise<void> => shards.close())
  const link = await shards.open(0)
  const other = await shards.open(1)
  const slots = ShardSlots.of({
    link,
    name: 'zones',
    mover: new StillMover(),
  })
  const router = ShardRouter.of({ link, slots })
  const gateway = new Gateway(link)
  const pool = new WorkerPool<number, number>({
    script: fixture('square'),
    workers: 1,
  })
  cleanups.push((): Promise<void> => pool.close())
  const group = new WorkerGroup({ script: fixture('thread'), workers: 1 })
  const cluster = new Cluster({ script: fixture('worker'), workers: 2 })

  expect(links).toEqual([link, other])
  expect(tables).toEqual([slots])
  expect(routers).toEqual([router])
  expect(gateways).toEqual([gateway])
  expect(pools).toEqual([pool])
  expect(groups).toEqual([group])
  expect(clusters).toEqual([cluster])
  expect(pool.stats.threads).toBe(1)
  expect(cluster.workers.map(({ pid }): number | null => pid)).toEqual([
    null,
    null,
  ])

  other.on('hello', (): void => undefined)
  link.send(1, 'hello', 'there')
  const connection = (): ShardConnection | null =>
    link.members.connections[0] ?? null
  while (connection()?.isConnected !== true) await Bun.sleep(5)
  await Bun.sleep(20)
  expect(connection()).toMatchObject({ shard: 1, pending: 0, failures: 0 })
  expect(connection()?.bytes).toBeGreaterThan(0)

  await other.close()
  while (connection()?.failures === 0) await Bun.sleep(5)
  expect(connection()?.isConnected).toBe(false)
})

test('loads a module before the script of every worker and thread', async (): Promise<void> => {
  const folder = mkdtempSync(join(tmpdir(), 'netify preload '))
  const log = join(folder, 'log')
  const preload = join(folder, 'preload/index.ts')
  mkdirSync(join(folder, 'preload'))
  copyFileSync(fixture('preload'), preload)
  process.env[RuntimePreload.variable] = preload
  process.env['PRELOAD_LOG'] = log
  cleanups.push((): void => {
    process.env[RuntimePreload.variable] = ''
    process.env['PRELOAD_LOG'] = ''
    rmSync(folder, { recursive: true })
  })

  const cluster = new Cluster({ script: fixture('spread'), workers: 1 }).start()
  cleanups.push((): Promise<void> => cluster.stop())

  let lines: string[] = []
  const deadline = performance.now() + 4000
  while (lines.length < 2 && performance.now() < deadline) {
    await Bun.sleep(20)
    if (existsSync(log)) lines = readFileSync(log, 'utf8').trim().split('\n')
  }

  expect(lines.toSorted()).toEqual(['process', 'thread'])
})
