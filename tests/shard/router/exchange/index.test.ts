import { afterEach, describe, expect, test } from 'bun:test'

import { ShardRouter, ShardSlots } from '../../../../src/index.ts'
import { caught } from '../../../fixtures/rejection/index.ts'
import { LocalShards } from '../../../fixtures/shards/index.ts'
import { SlowTaker } from '../../../fixtures/taker/index.ts'
import { Zones } from '../../../fixtures/zones/index.ts'

let shards: LocalShards | null = null
let zones: Zones | null = null

afterEach(async (): Promise<void> => {
  zones?.slots.close()
  zones = null
  await shards?.close()
  shards = null
})

describe('RouteExchange', (): void => {
  test('waits for a slot on the move before answering for it', async (): Promise<void> => {
    shards = new LocalShards(2)
    const [first, second] = await shards.openAll()
    if (!first || !second) throw new Error('Shards are missing')

    const taker = new SlowTaker(second)
    zones = new Zones(first)
    const { slots } = zones
    await LocalShards.until((): boolean => slots.stats.held > 1500)
    const router = ShardRouter.of({ link: first, slots, retries: 0 })
    const served: string[] = []
    router.handle<string, string>('buy', (item: string): string => {
      served.push(item)
      return item
    })

    void slots.drain()
    await LocalShards.until((): boolean => taker.offered.size > 0)
    const key = [...Array(10_000).keys()].find((candidate: number): boolean =>
      taker.offered.has(ShardSlots.slotOf(candidate)),
    )
    if (key === undefined) throw new Error('Key is missing')

    const owner = slots.ownerOf(key)
    const ask = (item: string): Promise<unknown> =>
      second.request<unknown>(0, 'netify:route:ask:buy', [key, item])
    const asked = [ask('sword'), router.ask<string>(key, 'buy', 'shield')]
    await Bun.sleep(50)
    const early = [...served]
    taker.settle(false)
    const answers = await Promise.all<unknown>(asked)

    expect<number | null>(owner).toBeNull()
    expect<boolean>(slots.owns(key)).toBe(true)
    expect<string[]>(early).toEqual([])
    expect<unknown[]>(answers).toEqual([{ ok: true, value: 'sword' }, 'shield'])

    taker.offered.clear()
    await LocalShards.until((): boolean =>
      taker.offered.has(ShardSlots.slotOf(key)),
    )
    const late = ask('bow')
    const stuck = caught(router.ask<string>(key, 'buy', 'axe', { timeout: 60 }))
    const timedOut = await stuck
    taker.settle(true)

    expect<string>(timedOut.message).toBe('Request timed out')
    expect<unknown>(await late).toEqual({ ok: false, moved: true, owner: 1 })
    expect<string[]>(served.toSorted()).toEqual(['shield', 'sword'])
  })
})
