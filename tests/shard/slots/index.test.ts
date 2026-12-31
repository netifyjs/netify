import { afterEach, describe, expect, test } from 'bun:test'
import { mkdtempSync, rmSync } from 'node:fs'
import { writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import {
  FileDiscovery,
  ShardLink,
  ShardSlots,
  SlotBalancer,
  SlotTable,
  type ShardPeer,
} from '../../../src/shard/index.ts'
import { type LogEntry, MemoryLogger } from '../../fixtures/logger/index.ts'
import { KeyMover } from '../../fixtures/mover/index.ts'
import { LocalShards } from '../../fixtures/shards/index.ts'
import { Zones } from '../../fixtures/zones/index.ts'

/**
 * One shard with its link, slots and mover
 */
type Node = {
  /**
   * The link
   */
  readonly link: ShardLink

  /**
   * Its slots
   */
  readonly slots: ShardSlots

  /**
   * What lives in them
   */
  readonly mover: KeyMover

  /**
   * What the slots logged
   */
  readonly logger: MemoryLogger
}

const open: Node[] = []
const folders: string[] = []

afterEach(async (): Promise<void> => {
  for (const node of open.splice(0)) {
    node.slots.close()
    await node.link.close()
  }

  for (const folder of folders.splice(0)) {
    rmSync(folder, { recursive: true, force: true })
  }
})

/**
 * A fresh folder for sockets and lists
 */
const folder = (): string => {
  const made = mkdtempSync(join(tmpdir(), 'netify-slots-'))
  folders.push(made)
  return made
}

/**
 * Opens slots on a link
 * @param link the link
 * @param mover what lives in the slots
 * @param balance whether load moves slots
 */
const start = (
  link: ShardLink,
  mover = new KeyMover(),
  balance = false,
): Node => {
  const logger = new MemoryLogger()
  const slots = ShardSlots.of({
    link,
    name: 'zones',
    mover,
    balance,
    settle: 100,
    interval: 100,
    logger,
  })
  const node: Node = { link, slots, mover, logger }
  open.push(node)
  return node
}

/**
 * Writes the member list a FileDiscovery reads
 * @param path the file
 * @param members id and socket of each shard
 */
const list = async (
  path: string,
  members: readonly (readonly [number, string])[],
): Promise<void> => {
  await writeFile(
    path,
    JSON.stringify(
      members.map(([id, unix]: readonly [number, string]) => ({
        id,
        address: { unix },
      })),
    ),
  )
}

/**
 * Joins a cluster kept in a file
 * @param path the file
 * @param id this shard
 * @param address its socket
 */
const enter = (
  path: string,
  id: number,
  address: ShardPeer,
): Promise<ShardLink> =>
  ShardLink.open({
    id,
    discovery: new FileDiscovery({ path }),
    address,
    secret: 'forest',
    refresh: 50,
    logger: new MemoryLogger(),
  })

/**
 * Slots served by more than one node, and how many are held at all
 * @param nodes every node
 */
const census = (
  nodes: readonly Node[],
): readonly [twice: number, held: number] => {
  let twice = 0
  let held = 0
  for (let slot = 0; slot < SlotTable.size; slot++) {
    const serving = nodes.filter((node: Node): boolean =>
      node.slots.serves(slot),
    )
    if (serving.length > 1) twice += 1
    if (nodes.some((node: Node): boolean => node.slots.holds(slot))) held += 1
  }

  return [twice, held]
}

/**
 * Waits for a condition, checking that no slot is ever held twice
 * @param nodes every node
 * @param done when to stop
 */
const until = async (
  nodes: readonly Node[],
  done: () => boolean,
): Promise<number> => {
  let worst = 0
  for (let attempt = 0; attempt < 400 && !done(); attempt++) {
    worst = Math.max(worst, census(nodes)[0])
    await Bun.sleep(10)
  }

  return Math.max(worst, census(nodes)[0])
}

describe('ShardSlots', (): void => {
  test('spreads every slot over fixed shards once', async (): Promise<void> => {
    const base = folder()
    const peers = [0, 1, 2].map((id: number): ShardPeer => ({
      unix: join(base, `${String(id)}.sock`),
    }))
    const nodes = await Promise.all(
      [0, 1, 2].map(async (id: number): Promise<Node> =>
        start(await ShardLink.open({ id, peers })),
      ),
    )

    const twice = await until(
      nodes,
      (): boolean =>
        census(nodes)[1] === SlotTable.size &&
        nodes.every(
          (node: Node): boolean =>
            node.slots.ownerOf('lobby') !== null &&
            node.slots.ownerOf('lobby') === nodes[0]?.slots.ownerOf('lobby'),
        ),
    )
    const owner = nodes[0]?.slots.ownerOf('lobby')

    expect<number>(twice).toBe(0)
    expect<readonly [number, number]>(census(nodes)).toEqual([
      0,
      SlotTable.size,
    ])
    expect<boolean>(
      nodes.every((node: Node): boolean => node.slots.stats.held > 1000),
    ).toBe(true)
    expect<(number | null)[]>(
      nodes.map((node: Node): number | null => node.slots.ownerOf('lobby')),
    ).toEqual([owner ?? -1, owner ?? -1, owner ?? -1])
  })

  test('moves slots and what is in them to a shard that joins, never holding one twice', async (): Promise<void> => {
    const base = folder()
    const path = join(base, 'shards.json')
    const sockets = [0, 1, 2].map((id: number): string =>
      join(base, `${String(id)}.sock`),
    )
    await list(path, [
      [0, sockets[0] ?? ''],
      [1, sockets[1] ?? ''],
    ])
    const first = [
      start(await enter(path, 0, { unix: sockets[0] ?? '' })),
      start(await enter(path, 1, { unix: sockets[1] ?? '' })),
    ]
    await until(first, (): boolean => census(first)[1] === SlotTable.size)
    const owner = first.find((node: Node): boolean => node.slots.owns('arena'))
    owner?.mover.add('arena')

    await list(path, [
      [0, sockets[0] ?? ''],
      [1, sockets[1] ?? ''],
      [2, sockets[2] ?? ''],
    ])
    const third = start(await enter(path, 2, { unix: sockets[2] ?? '' }))
    const nodes = [...first, third]
    const twice = await until(
      nodes,
      (): boolean =>
        third.slots.stats.held > 1200 &&
        nodes.every((node: Node): boolean => node.slots.stats.moving === 0),
    )
    const holder = nodes.find((node: Node): boolean => node.slots.owns('arena'))

    expect<number>(twice).toBe(0)
    expect<readonly [number, number]>(census(nodes)).toEqual([
      0,
      SlotTable.size,
    ])
    expect<string[] | undefined>(
      holder?.mover.slots.get(SlotTable.slotOf('arena')),
    ).toEqual(['arena'])
    expect<number>(
      nodes.filter((node: Node): boolean =>
        node.mover.slots.has(SlotTable.slotOf('arena')),
      ).length,
    ).toBe(1)
  })

  test('keeps a slot where it was if the new shard turns it down', async (): Promise<void> => {
    const base = folder()
    const path = join(base, 'shards.json')
    const sockets = [join(base, '0.sock'), join(base, '1.sock')]
    await list(path, [[0, sockets[0] ?? '']])
    const first = start(await enter(path, 0, { unix: sockets[0] ?? '' }))
    await until(
      [first],
      (): boolean => first.slots.stats.held === SlotTable.size,
    )

    await list(path, [
      [0, sockets[0] ?? ''],
      [1, sockets[1] ?? ''],
    ])
    const refusing = new KeyMover()
    refusing.refusing = true
    const second = start(
      await enter(path, 1, { unix: sockets[1] ?? '' }),
      refusing,
    )
    await until([first, second], (): boolean => first.slots.stats.refused > 8)

    expect<readonly [number, number]>(census([first, second])).toEqual([
      0,
      SlotTable.size,
    ])
    expect<number>(second.slots.stats.held).toBe(0)
    expect<number>(first.mover.dropped.length).toBe(0)
  })

  test('drains a shard before it leaves and fences one dropped from the list', async (): Promise<void> => {
    const base = folder()
    const path = join(base, 'shards.json')
    const sockets = [0, 1, 2].map((id: number): string =>
      join(base, `${String(id)}.sock`),
    )
    const everyone: [number, string][] = [0, 1, 2].map(
      (id: number): [number, string] => [id, sockets[id] ?? ''],
    )
    await list(path, everyone)
    const nodes = await Promise.all(
      [0, 1, 2].map(async (id: number): Promise<Node> =>
        start(await enter(path, id, { unix: sockets[id] ?? '' })),
      ),
    )
    await until(nodes, (): boolean => census(nodes)[1] === SlotTable.size)
    const [kept, leaving, fenced] = nodes

    await leaving?.slots.drain()
    await list(path, [everyone[0] ?? [0, ''], everyone[2] ?? [2, '']])
    await until(nodes, (): boolean => kept?.link.members.count === 2)
    await list(path, [everyone[0] ?? [0, '']])
    await until(nodes, (): boolean => fenced?.link.members.isFenced === true)

    expect<number | undefined>(leaving?.slots.stats.held).toBe(0)
    expect<boolean | undefined>(fenced?.link.members.isFenced).toBe(true)
    expect<number | undefined>(fenced?.slots.stats.held).toBe(0)
    expect<number>(fenced?.mover.dropped.length ?? 0).toBeGreaterThan(1000)
  })

  test('waits for a dropped shard that lost the list to stop before taking its slots', async (): Promise<void> => {
    const base = folder()
    const paths = [join(base, 'kept.json'), join(base, 'cut.json')]
    const sockets = [join(base, '0.sock'), join(base, '1.sock')]
    const both: [number, string][] = [
      [0, sockets[0] ?? ''],
      [1, sockets[1] ?? ''],
    ]
    for (const path of paths) await list(path, both)
    const nodes = await Promise.all(
      [0, 1].map(async (id: number): Promise<Node> =>
        start(
          await ShardLink.open({
            id,
            discovery: new FileDiscovery({
              /**
               * Each shard reads its own copy
               */
              path: paths[id] ?? '',
              /**
               * Outlasts a survey round
               */
              lease: 4000,
            }),
            address: { unix: sockets[id] ?? '' },
            secret: 'forest',
            refresh: 50,
            logger: new MemoryLogger(),
          }),
        ),
      ),
    )
    await until(nodes, (): boolean => census(nodes)[1] === SlotTable.size)
    const [kept, cut] = nodes

    rmSync(paths[1] ?? '')
    await list(paths[0] ?? '', [both[0] ?? [0, '']])
    const twice = await until(
      nodes,
      (): boolean => kept?.slots.stats.held === SlotTable.size,
    )

    expect<number>(twice).toBe(0)
    expect<boolean | undefined>(cut?.link.members.isFenced).toBe(true)
    expect<number | undefined>(kept?.slots.stats.held).toBe(SlotTable.size)
  })
})

describe('ShardSlots draining', (): void => {
  test('moves every slot it can, stops waiting for the rest and says so once', async (): Promise<void> => {
    const base = folder()
    const peers = [0, 1].map((id: number): ShardPeer => ({
      unix: join(base, `${String(id)}.sock`),
    }))
    const nodes = await Promise.all(
      [0, 1].map(async (id: number): Promise<Node> =>
        start(await ShardLink.open({ id, peers })),
      ),
    )
    await until(nodes, (): boolean => census(nodes)[1] === SlotTable.size)
    const [leaving] = nodes
    if (leaving === undefined) throw new Error('Shard is missing')

    leaving.mover.stuckBelow = SlotTable.size / 2
    const stuck = Array.from(
      { length: SlotTable.size / 2 },
      (_: unknown, slot: number): number => slot,
    ).filter((slot: number): boolean => leaving.slots.holds(slot)).length
    await leaving.slots.drain(4000)
    const before = leaving.link.stats.requests
    await Bun.sleep(500)
    const idle = leaving.link.stats.requests - before
    const logged = leaving.logger.entries.filter(
      (entry: LogEntry): boolean =>
        entry.message === 'Slot could not be packed',
    )

    expect<number>(leaving.slots.stats.held).toBe(stuck)
    expect<number>(idle).toBeLessThan(10)
    expect<number>(logged.length).toBe(stuck)
    expect<number>(
      leaving.logger.entries.filter(
        (entry: LogEntry): boolean =>
          entry.message === 'Slots were left behind',
      ).length,
    ).toBe(1)
  }, 10000)
})

describe('ShardSlots balancing', (): void => {
  test('moves busy slots off the busiest shard', async (): Promise<void> => {
    const base = folder()
    const peers = [0, 1].map((id: number): ShardPeer => ({
      unix: join(base, `${String(id)}.sock`),
    }))
    const nodes = await Promise.all(
      [0, 1].map(async (id: number): Promise<Node> =>
        start(await ShardLink.open({ id, peers }), new KeyMover(), true),
      ),
    )
    await until(nodes, (): boolean => census(nodes)[1] === SlotTable.size)
    const [busy, quiet] = nodes
    for (let room = 0; room < 400 && busy !== undefined; room++) {
      const key = `room-${String(room)}`
      if (busy.slots.owns(key)) busy.mover.add(key)
    }

    const total = busy?.mover.slots.size ?? 0
    const load = (node: Node | undefined): number =>
      [...(node?.mover.slots.values() ?? [])].reduce(
        (sum: number, keys: string[]): number => sum + keys.length,
        0,
      )
    const twice = await until(
      nodes,
      (): boolean =>
        Math.abs(load(busy) - load(quiet)) < 40 &&
        nodes.every((node: Node): boolean => node.mover.frozen.size === 0),
    )

    expect<number>(twice).toBe(0)
    expect<number>(load(quiet)).toBeGreaterThan(60)
    expect<number>(
      (busy?.mover.slots.size ?? 0) + (quiet?.mover.slots.size ?? 0),
    ).toBe(total)
  }, 15000)

  test('stops serving once its link closes', async (): Promise<void> => {
    const shards = new LocalShards(2)
    const [first, second] = await shards.openAll()
    if (!first || !second) throw new Error('Shards are missing')

    const kept = new Zones(first)
    const closed = new Zones(second)
    await LocalShards.until(
      (): boolean => Zones.held(kept, closed) === SlotTable.size,
    )
    const slot = [...Array(SlotTable.size).keys()].find((id: number): boolean =>
      closed.slots.serves(id),
    )
    if (slot === undefined) throw new Error('Slot is missing')

    closed.mover.slots.set(slot, ['dan'])
    await second.close()
    const { held } = closed.slots.stats
    const isServed = closed.slots.serves(slot)
    closed.slots.close()
    kept.slots.close()
    await shards.close()

    expect<number>(held).toBe(0)
    expect<boolean>(isServed).toBe(false)
    expect<string[] | undefined>(closed.mover.slots.get(slot)).toEqual(['dan'])
  })
})

describe('SlotBalancer', (): void => {
  test('moves the slot that best evens out two shards and leaves even ones alone', (): void => {
    const balancer = new SlotBalancer({ tolerance: 0.1, floor: 2 })
    const uneven = new Map([
      [
        0,
        new Map([
          [1, 40],
          [2, 30],
          [3, 5],
        ]),
      ],
      [1, new Map([[4, 10]])],
    ])
    const even = new Map([
      [0, new Map([[1, 20]])],
      [1, new Map([[2, 19]])],
    ])

    expect(balancer.pick(uneven)).toEqual({ slot: 2, to: 1 })
    expect(balancer.pick(even)).toBeNull()
  })
})
