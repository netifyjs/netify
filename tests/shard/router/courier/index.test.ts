import { afterEach, describe, expect, test } from 'bun:test'

import {
  ShardRouter,
  ShardSlots,
  type ShardLink,
} from '../../../../src/index.ts'
import { RouteCourier } from '../../../../src/shard/router/courier/index.ts'
import type { RouteOwners } from '../../../../src/shard/router/owners/index.ts'
import type { RouteTally } from '../../../../src/shard/router/tally/index.ts'
import { RouteWire } from '../../../../src/shard/router/wire/index.ts'
import { MemoryLogger } from '../../../fixtures/logger/index.ts'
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

  test('logs dropped inbound messages past the hold cap and redirect errors', async (): Promise<void> => {
    const logger = new MemoryLogger()
    let onMessage: ((payload: unknown, from: number) => void) | null = null
    let gate = Promise.withResolvers<undefined>()
    let shouldFail = false

    const fakeLink = {
      /**
       * Local shard id
       */
      id: 0,
      /**
       * Link stays open during the test
       */
      isOpen: true,
      /**
       * Captures the registered route listener
       */
      on: (
        _topic: string,
        handler: (payload: unknown, from: number) => void,
      ): void => {
        onMessage = handler
      },
      /**
       * Ignores listener cleanup
       */
      off: (): void => undefined,
      /**
       * Claims peer 1 is connected
       */
      members: { has: (): boolean => true },
      /**
       * Succeeds on normal forward
       */
      send: (): boolean => true,
    } as unknown as ShardLink

    const fakeOwners = {
      /**
       * Treats every key as moving
       */
      isAway: (): boolean => true,
      /**
       * Routes back to shard 1 once settled
       */
      ownerOf: (): number => 1,
      /**
       * Waits on the gate or throws on failure
       */
      settled: async (): Promise<void> => {
        if (shouldFail) throw new Error('Slot move broke')

        await gate.promise
      },
    } as unknown as RouteOwners

    const tally: RouteTally = {
      asked: 0,
      answered: 0,
      retries: 0,
      failures: 0,
      sent: 0,
      received: 0,
      dropped: 0,
      scattered: 0,
    }

    const courier = new RouteCourier(
      fakeLink,
      new RouteWire('netify:route:'),
      fakeOwners,
      tally,
      logger,
    )
    courier.register('note', (): void => undefined)
    const deliver = onMessage as
      ((payload: unknown, from: number) => void) | null
    if (deliver === null) throw new Error('Listener was not registered')

    for (let index = 0; index < 4100; index++) {
      deliver(['key', index], 2)
    }

    expect<number>(logger.entries.length).toBe(1)
    expect<string | undefined>(logger.entries[0]?.message).toBe(
      'Routed hold queue is full',
    )
    expect<unknown>(logger.entries[0]?.fields['topic']).toBe('note')
    expect<unknown>(logger.entries[0]?.fields['from']).toBe(2)
    expect<number>(courier.waiting).toBe(4096)
    expect<number>(tally.dropped).toBe(4)

    gate.resolve(undefined)
    await Bun.sleep(10)

    gate = Promise.withResolvers<undefined>()
    for (let index = 0; index < 4100; index++) {
      deliver(['key', index], 2)
    }

    expect<number>(logger.entries.length).toBe(2)
    expect<string | undefined>(logger.entries[1]?.message).toBe(
      'Routed hold queue is full',
    )

    gate.resolve(undefined)
    await Bun.sleep(10)

    shouldFail = true
    deliver(['key', 'fail'], 3)
    await Bun.sleep(10)

    expect<number>(logger.entries.length).toBe(3)
    expect<string | undefined>(logger.entries[2]?.message).toBe(
      'Routed redirect failed',
    )
    expect<unknown>(logger.entries[2]?.fields['topic']).toBe('note')
    expect<unknown>(logger.entries[2]?.fields['from']).toBe(3)
    expect<boolean>(logger.entries[2]?.fields['err'] instanceof Error).toBe(
      true,
    )
    courier.close()
  })
})
