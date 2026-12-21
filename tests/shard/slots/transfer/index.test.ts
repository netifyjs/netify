import { afterEach, describe, expect, test } from 'bun:test'

import { SlotTable } from '../../../../src/index.ts'
import type { SlotAnswer } from '../../../../src/shard/slots/owners/answer/index.ts'
import type { LogEntry } from '../../../fixtures/logger/index.ts'
import { Roster } from '../../../fixtures/roster/index.ts'
import { LocalShards } from '../../../fixtures/shards/index.ts'
import { SlowTaker } from '../../../fixtures/taker/index.ts'
import { Zones } from '../../../fixtures/zones/index.ts'

let shards: LocalShards | null = null
const open: Zones[] = []

afterEach(async (): Promise<void> => {
  for (const zones of open.splice(0)) zones.slots.close()
  await shards?.close()
  shards = null
})

describe('SlotTransfer', (): void => {
  test('waits longer each time a slot is turned down and logs it once', async (): Promise<void> => {
    shards = new LocalShards(2)
    const [first, second] = await shards.openAll()
    if (!first || !second) throw new Error('Shards are missing')

    const staying = new Zones(first)
    const leaving = new Zones(second)
    open.push(staying, leaving)
    await LocalShards.until(
      (): boolean => Zones.held(staying, leaving) === SlotTable.size,
    )

    staying.mover.refusing = true
    await leaving.slots.drain(1500)

    const packs = leaving.mover.packs
    const refused = staying.logger.entries.filter(
      (entry: LogEntry): boolean => entry.message === 'Slot was turned down',
    )
    expect<number>(packs.size).toBeGreaterThan(256)
    expect<number>(Math.max(...packs.values())).toBeLessThan(5)
    expect<number>(refused.length).toBe(packs.size)
  })

  test('keeps serving until the new shard has its slots open', async (): Promise<void> => {
    shards = new LocalShards(2)
    const roster = new Roster(shards.peers, [0])
    const first = new Zones(await shards.join(0, roster))
    open.push(first)
    await LocalShards.until(
      (): boolean => first.slots.stats.held === SlotTable.size,
    )

    roster.listed = [0, 1]
    const joiner = await shards.join(1, new Roster(shards.peers, [0, 1]))
    await Bun.sleep(700)
    const frozen = first.mover.frozen.size
    const second = new Zones(joiner)
    open.push(second)
    await LocalShards.until((): boolean => second.slots.stats.held > 1500)

    expect<number>(frozen).toBe(0)
    expect<number>(second.slots.stats.held).toBeGreaterThan(1500)
  })

  test('settles a slot two shards hold the moment one offers it', async (): Promise<void> => {
    shards = new LocalShards(2)
    const [first, second] = await shards.openAll()
    if (!first || !second) throw new Error('Shards are missing')

    second.handle(Zones.topic('claims'), (): number[] => [])
    const zones = new Zones(first)
    open.push(zones)
    await LocalShards.until((): boolean => zones.slots.stats.held > 0)

    const [older, newer] = [...Array(SlotTable.size).keys()].filter(
      (slot: number): boolean => zones.slots.serves(slot),
    )
    if (older === undefined || newer === undefined) {
      throw new Error('Slots are missing')
    }

    zones.mover.slots.set(older, ['mine']).set(newer, ['mine'])
    const bytes = new TextEncoder().encode('["theirs"]')
    const taken = await second.request<boolean[]>(0, Zones.topic('adopt'), {
      key: 'other:1',
      parcels: [
        { slot: older, stamp: 1, bytes },
        { slot: newer, stamp: 9, bytes },
      ],
    })

    expect<boolean[]>(taken).toEqual([true, true])
    expect<string[] | undefined>(zones.mover.slots.get(older)).toEqual(['mine'])
    expect<string[] | undefined>(zones.mover.slots.get(newer)).toEqual([
      'theirs',
    ])
    expect<number[]>(zones.mover.dropped).toEqual([newer])
  })

  test('says a move it no longer remembers is lost', async (): Promise<void> => {
    shards = new LocalShards(2)
    const [first, second] = await shards.openAll()
    if (!first || !second) throw new Error('Shards are missing')

    const zones = new Zones(first)
    open.push(zones)
    const offer = (key: string): Promise<boolean[]> =>
      second.request<boolean[]>(0, Zones.topic('adopt'), {
        key,
        parcels: [null],
      })
    const holds = (key: string): Promise<SlotAnswer> =>
      second.request<SlotAnswer>(0, Zones.topic('holds'), key)

    await offer('sender:1')
    const known = await holds('sender:1')
    for (let batch = 0; batch < 5; batch++) {
      await Promise.all(
        Array.from({ length: 4000 }, (_: unknown, index: number) =>
          offer(`other:${String(batch * 4000 + index)}`),
        ),
      )
    }

    const forgotten = await holds('sender:1')
    const unseen = await holds('sender:2')

    expect<SlotAnswer>(known).toEqual({
      taken: [false],
      process: first.process,
    })
    expect<boolean>(forgotten.process === first.process).toBe(false)
    expect<SlotAnswer>(unseen).toEqual({
      taken: null,
      process: first.process,
      sure: true,
    })
  })

  test('still hears how a move went after closing', async (): Promise<void> => {
    shards = new LocalShards(2)
    const [first, second] = await shards.openAll()
    if (!first || !second) throw new Error('Shards are missing')

    const taker = new SlowTaker(second)
    const { slots, mover } = new Zones(first)
    await LocalShards.until((): boolean => slots.stats.held > 1500)
    void slots.drain()
    await LocalShards.until((): boolean => taker.offered.size === 256)
    slots.close()
    const [moving] = taker.offered
    const isOwned = moving === undefined || slots.holds(moving)
    taker.settle(true)
    await LocalShards.until((): boolean => mover.frozen.size === 0, 500)

    expect<boolean>(isOwned).toBe(false)
    expect<number>(mover.frozen.size).toBe(0)
    expect<number>(slots.stats.held).toBe(0)
  })
})
