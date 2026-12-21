import { afterEach, describe, expect, test } from 'bun:test'

import { ShardRouter, ShardSlots } from '../../../../src/index.ts'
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

describe('RouteCourier', (): void => {
  test('passes a message on to wherever its slot went', async (): Promise<void> => {
    shards = new LocalShards(2)
    const [first, second] = await shards.openAll()
    if (!first || !second) throw new Error('Shards are missing')

    const taker = new SlowTaker(second)
    zones = new Zones(first)
    const { slots } = zones
    await LocalShards.until((): boolean => slots.stats.held > 1500)
    const router = ShardRouter.of({ link: first, slots })
    const heard: string[] = []
    router.on<string>('note', (note: string, from: number): void => {
      heard.push(`${note} from ${String(from)}`)
    })
    const passed: unknown[] = []
    second.on('netify:route:send:note', (data: unknown): void => {
      passed.push(data)
    })

    void slots.drain()
    await LocalShards.until((): boolean => taker.offered.size > 0)
    const key = [...Array(10_000).keys()].find((candidate: number): boolean =>
      taker.offered.has(ShardSlots.slotOf(candidate)),
    )
    if (key === undefined) throw new Error('Key is missing')

    const sent = router.send(key, 'note', 'local')
    second.send(0, 'netify:route:send:note', [key, 'moving'])
    await Bun.sleep(50)
    const early = [...heard, ...passed]
    taker.settle(true)
    await LocalShards.until((): boolean => passed.length === 2)
    second.send(0, 'netify:route:send:note', [key, 'late'])
    await LocalShards.until((): boolean => passed.length === 3)
    second.send(0, 'netify:route:send:note', [key, 'lost', 1])
    await Bun.sleep(50)

    expect<boolean>(sent).toBe(true)
    expect<unknown[]>(early).toEqual([])
    expect<string[]>(heard).toEqual([])
    expect<unknown[]>(passed).toEqual([
      [key, 'local', 0],
      [key, 'moving', 1],
      [key, 'late', 1],
    ])
  })
})
