import { afterEach, describe, expect, test } from 'bun:test'

import { SlotTable } from '../../../../src/index.ts'
import { peerOf } from '../../../fixtures/connection/index.ts'
import { LocalShards } from '../../../fixtures/shards/index.ts'
import { Zones } from '../../../fixtures/zones/index.ts'

let shards: LocalShards | null = null
const open: Zones[] = []

afterEach(async (): Promise<void> => {
  for (const zones of open.splice(0)) zones.slots.close()
  await shards?.close()
  shards = null
})

/**
 * How many slots a shard places on the one serving them
 * @param seen the shard being asked
 * @param all every shard
 */
const agreed = (seen: Zones, all: readonly Zones[]): number => {
  let right = 0
  for (let slot = 0; slot < SlotTable.size; slot++) {
    const owner = all.findIndex((zones: Zones): boolean =>
      zones.slots.serves(slot),
    )
    if (seen.slots.ownerOfSlot(slot) === owner) right += 1
  }

  return right
}

describe('SlotSync', (): void => {
  test('catches a shard up on moves it missed while disconnected', async (): Promise<void> => {
    shards = new LocalShards(3)
    const links = await shards.openAll()
    const [first, second, third] = links
    if (!first || !second || !third) throw new Error('Shards are missing')

    const all = links.map((link: (typeof links)[number]) => new Zones(link))
    open.push(...all)
    const [leaving, taking, watching] = all
    if (!leaving || !taking || !watching) throw new Error('Shards are missing')

    await LocalShards.until((): boolean => Zones.held(...all) === 4096)
    await LocalShards.until((): boolean => agreed(watching, all) === 4096)
    taking.mover.onUnpack = (): void => {
      void peerOf(second, 2).channel?.close()
      taking.mover.onUnpack = null
    }
    await leaving.slots.drain()
    await LocalShards.until((): boolean => agreed(watching, all) === 4096, 3000)

    expect<number>(agreed(watching, all)).toBe(4096)
  })

  test('gives slots back to a drained shard that starts again', async (): Promise<void> => {
    shards = new LocalShards(2)
    const [first, second] = await shards.openAll()
    if (!first || !second) throw new Error('Shards are missing')

    const staying = new Zones(first)
    const leaving = new Zones(second)
    open.push(staying)
    await LocalShards.until(
      (): boolean => Zones.held(staying, leaving) === SlotTable.size,
    )
    await leaving.slots.drain()
    leaving.slots.close()
    await second.close()

    const back = new Zones(await shards.open(1))
    open.push(back)
    await LocalShards.until((): boolean => back.slots.stats.held > 1500, 4000)
    await LocalShards.until((): boolean => staying.slots.stats.moving === 0)

    expect<number>(back.slots.stats.held).toBeGreaterThan(1500)
    expect<number>(Zones.held(staying, back)).toBe(SlotTable.size)
  })
})
