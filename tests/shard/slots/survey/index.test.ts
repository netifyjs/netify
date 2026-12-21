import { afterEach, describe, expect, test } from 'bun:test'

import { SlotTable } from '../../../../src/index.ts'
import { Roster } from '../../../fixtures/roster/index.ts'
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
 * A slot that hashes to one shard, whoever else is around
 * @param homes members and the shard they'd all pick
 */
const slotFor = (
  ...homes: readonly (readonly [members: readonly number[], home: number])[]
): number => {
  for (let slot = 0; slot < SlotTable.size; slot++) {
    const fits = homes.every(
      ([members, home]: readonly [readonly number[], number]): boolean =>
        SlotTable.highest(slot, members) === home,
    )
    if (fits) return slot
  }

  throw new Error('No slot fits')
}

describe('SlotSurvey', (): void => {
  test('never takes a slot that moved to a shard it has not heard of', async (): Promise<void> => {
    shards = new LocalShards(3)
    const [here, late, fresh] = [0, 1, 2]
    const roster = new Roster(shards.peers, [here])
    const first = new Zones(await shards.join(here, roster))
    open.push(first)
    await LocalShards.until(
      (): boolean => first.slots.stats.held === SlotTable.size,
    )

    const slot = slotFor([[here, late], late], [[here, late, fresh], fresh])
    first.mover.busy.add(slot)
    first.mover.slots.set(slot, ['ana'])
    roster.listed = [here, late]
    const behind = new Roster(shards.peers, [here, late])
    const second = new Zones(await shards.join(late, behind))
    open.push(second)
    await LocalShards.until(
      (): boolean =>
        first.slots.stats.moving === 0 && second.slots.stats.held > 1500,
    )

    roster.listed = [here, late, fresh]
    const third = new Zones(
      await shards.join(fresh, new Roster(shards.peers, [here, late, fresh])),
    )
    open.push(third)
    first.mover.busy.clear()
    await LocalShards.until((): boolean => third.slots.serves(slot))
    const twice = await LocalShards.until(
      (): boolean => second.slots.serves(slot),
      2500,
    )
    behind.listed = [here, late, fresh]
    await Bun.sleep(300)

    expect<boolean>(twice).toBe(false)
    expect<boolean>(second.slots.serves(slot)).toBe(false)
    expect<string[] | undefined>(third.mover.slots.get(slot)).toEqual(['ana'])
  })

  test('keeps a slot it promised for the shard that asked first', async (): Promise<void> => {
    shards = new LocalShards(3)
    const [asked, first, second] = await shards.openAll()
    if (!asked || !first || !second) throw new Error('Shards are missing')

    const zones = new Zones(asked)
    open.push(zones)
    const slot = slotFor([[0, 1, 2], 2])
    const claims = Zones.topic('claims')
    const free = await second.request<number[]>(0, claims, [slot])
    const promised = await first.request<number[]>(0, claims, [slot])
    const parcel = { slot, stamp: 1, bytes: new TextEncoder().encode('[]') }
    const taken = await first.request<boolean[]>(0, Zones.topic('adopt'), {
      key: 'first:1',
      parcels: [parcel],
    })

    expect<number[]>(free).toEqual([])
    expect<number[]>(promised).toEqual([slot])
    expect<boolean[]>(taken).toEqual([false])
    expect<boolean>(zones.slots.serves(slot)).toBe(false)
  })
})
