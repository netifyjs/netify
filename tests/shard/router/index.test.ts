import { afterEach, describe, expect, test } from 'bun:test'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import {
  ShardLink,
  ShardMap,
  ShardRouter,
  ShardSlots,
  type ScatterResult,
  type ShardPeer,
  type SlotMover,
} from '../../../src/shard/index.ts'
import { MemoryLogger } from '../../fixtures/logger/index.ts'

/**
 * Minimal in-memory slot mover for tests
 * @class
 */
class EmptyMover implements SlotMover {
  /**
   * Returns an empty payload for any slot
   */
  public pack(): Uint8Array {
    return new Uint8Array(0)
  }

  /**
   * Accepts an incoming slot payload
   */
  public unpack(): void {
    return
  }

  /**
   * Releases a moved slot
   */
  public release(): void {
    return
  }

  /**
   * Restores a slot after a refused move
   */
  public restore(): void {
    return
  }

  /**
   * Drops a lost slot
   */
  public drop(): void {
    return
  }

  /**
   * Reports zero load for any slot
   */
  public weight(): number {
    return 0
  }
}

/**
 * Pair of connected shards in a temporary socket directory
 */
type ClusterPair = {
  /**
   * First shard link
   */
  readonly zero: ShardLink

  /**
   * Second shard link
   */
  readonly one: ShardLink
}

const cleanups: (() => Promise<void> | void)[] = []
const folders: string[] = []

afterEach(async (): Promise<void> => {
  for (const cleanup of cleanups.splice(0).reverse()) {
    await cleanup()
  }

  for (const folder of folders.splice(0)) {
    rmSync(folder, {
      /**
       * Deletes socket files inside
       */
      recursive: true,
      /**
       * Ignores already removed folders
       */
      force: true,
    })
  }
})

/**
 * Opens two connected ShardLink instances over Unix sockets
 */
async function openPair(): Promise<ClusterPair> {
  const folder = mkdtempSync(join(tmpdir(), 'netify-router-'))
  folders.push(folder)

  const peers: readonly ShardPeer[] = [
    { unix: join(folder, 'shard-0.sock') },
    { unix: join(folder, 'shard-1.sock') },
  ]
  const zero = await ShardLink.open({
    /**
     * First shard id
     */
    id: 0,
    /**
     * Shared peer socket table
     */
    peers,
  })
  const one = await ShardLink.open({
    /**
     * Second shard id
     */
    id: 1,
    /**
     * Shared peer socket table
     */
    peers,
  })
  cleanups.push((): Promise<void> => one.close())
  cleanups.push((): Promise<void> => zero.close())

  return { zero, one }
}

/**
 * Returns the error thrown by a rejecting promise
 * @param promise promise expected to reject
 */
async function caught(promise: Promise<unknown>): Promise<Error> {
  try {
    await promise
  } catch (error) {
    if (error instanceof Error) return error
  }

  throw new Error('Expected promise to reject')
}

/**
 * Waits for a predicate to turn true
 * @param predicate condition to check
 * @param timeout milliseconds to wait
 */
async function waitUntil(
  predicate: () => boolean,
  timeout = 4000,
): Promise<void> {
  const deadline = performance.now() + timeout
  while (!predicate()) {
    if (performance.now() >= deadline) {
      throw new Error('Timed out waiting for condition')
    }

    await Bun.sleep(15)
  }
}

describe('ShardRouter', (): void => {
  test('routes ask locally without a network hop and remotely over ShardLink', async (): Promise<void> => {
    const { zero, one } = await openPair()
    const shards = new ShardMap({
      /**
       * Two shard cluster
       */
      count: 2,
    })

    const router0 = ShardRouter.of({
      /**
       * Shard 0 transport
       */
      link: zero,
      /**
       * Static shard hash map
       */
      shards,
    })
    const router1 = ShardRouter.of({
      /**
       * Shard 1 transport
       */
      link: one,
      /**
       * Static shard hash map
       */
      shards,
    })
    cleanups.push((): void => {
      router1.close()
      router0.close()
    })

    router0.handle<{ readonly value: number }, string>(
      'echo',
      (data: { readonly value: number }, from: number, key: string): string =>
        `s0:${key}:${String(from)}:${String(data.value)}`,
    )
    router1.handle<{ readonly value: number }, string>(
      'echo',
      (data: { readonly value: number }, from: number, key: string): string =>
        `s1:${key}:${String(from)}:${String(data.value)}`,
    )

    expect<number | null>(router0.ownerOf(0)).toBe(0)
    expect<boolean>(router0.owns(0)).toBe(true)
    expect<number | null>(router0.ownerOf(1)).toBe(1)
    expect<boolean>(router0.owns(1)).toBe(false)

    const localReply = await router0.ask<string>(0, 'echo', { value: 7 })
    expect<string>(localReply).toBe('s0:0:0:7')
    expect<number>(zero.stats.requests).toBe(0)

    const remoteReply = await router0.ask<string>(1, 'echo', { value: 9 })
    expect<string>(remoteReply).toBe('s1:1:0:9')
    expect<number>(zero.stats.requests).toBe(1)

    const missingError = await caught(router0.ask<string>(0, 'missing', null))
    expect<string>(missingError.message).toBe('Topic has no handler')
    expect(router0.stats).toMatchObject({ asked: 3, answered: 1, failures: 1 })
    expect(router1.stats).toMatchObject({ asked: 0, answered: 1, failures: 0 })
  })

  test('delivers fire-and-forget send locally and remotely', async (): Promise<void> => {
    const { zero, one } = await openPair()
    const shards = new ShardMap({
      /**
       * Two shard cluster
       */
      count: 2,
    })

    const router0 = ShardRouter.of({
      /**
       * Shard 0 transport
       */
      link: zero,
      /**
       * Static shard hash map
       */
      shards,
    })
    const router1 = ShardRouter.of({
      /**
       * Shard 1 transport
       */
      link: one,
      /**
       * Static shard hash map
       */
      shards,
    })
    cleanups.push((): void => {
      router1.close()
      router0.close()
    })

    const localEvents: string[] = []
    const remoteEvents: string[] = []
    router0.on<string>(
      'notify',
      (data: string, from: number, key: string): void => {
        localEvents.push(`${key}:${String(from)}:${data}`)
      },
    )
    router1.on<string>(
      'notify',
      (data: string, from: number, key: string): void => {
        remoteEvents.push(`${key}:${String(from)}:${data}`)
      },
    )

    expect<boolean>(router0.send(0, 'notify', 'here')).toBe(true)
    expect<string[]>(localEvents).toEqual(['0:0:here'])

    expect<boolean>(router0.send(1, 'notify', 'there')).toBe(true)
    await waitUntil((): boolean => remoteEvents.length === 1)
    expect<string[]>(remoteEvents).toEqual(['1:0:there'])
    expect(router0.stats).toMatchObject({ sent: 2, received: 1, dropped: 0 })
    expect(router1.stats).toMatchObject({ sent: 0, received: 1 })
  })

  test('scatters in parallel across shards and isolates per-shard failures', async (): Promise<void> => {
    const { zero, one } = await openPair()
    const shards = new ShardMap({
      /**
       * Two shard cluster
       */
      count: 2,
    })

    const router0 = ShardRouter.of({
      /**
       * Shard 0 transport
       */
      link: zero,
      /**
       * Static shard hash map
       */
      shards,
    })
    const router1 = ShardRouter.of({
      /**
       * Shard 1 transport
       */
      link: one,
      /**
       * Static shard hash map
       */
      shards,
    })
    cleanups.push((): void => {
      router1.close()
      router0.close()
    })

    router0.handleScatter<number, number>(
      'count',
      (data: number, from: number): number => data + from + 10,
    )
    router1.handleScatter<number, number>(
      'count',
      (data: number, from: number): number => data + from + 20,
    )

    const all = await router0.scatter<number>('count', 5)
    expect<readonly ScatterResult<number>[]>(all).toEqual([
      { shard: 0, ok: true, value: 15 },
      { shard: 1, ok: true, value: 25 },
    ])

    const peersOnly = await router0.scatter<number>('count', 5, {
      /**
       * Skip the local shard
       */
      includeSelf: false,
    })
    expect<readonly ScatterResult<number>[]>(peersOnly).toEqual([
      { shard: 1, ok: true, value: 25 },
    ])

    router0.handleScatter<null, string>('partial', (): string => 'ok-from-0')
    router1.handleScatter<null, string>('partial', (): string => {
      throw new Error('Shard 1 overloaded')
    })

    const partial = await router0.scatter<string>('partial', null)
    expect<number>(partial.length).toBe(2)
    expect<ScatterResult<string> | undefined>(partial[0]).toEqual({
      shard: 0,
      ok: true,
      value: 'ok-from-0',
    })
    expect<boolean | undefined>(partial[1]?.ok).toBe(false)
    if (partial[1] !== undefined && !partial[1].ok) {
      expect<string>(partial[1].error.message).toBe('Shard 1 overloaded')
    }
  })

  test('retries on slot migration and follows owner redirects with ShardSlots', async (): Promise<void> => {
    const { zero, one } = await openPair()
    const logger = new MemoryLogger()
    const slots0 = ShardSlots.of({
      /**
       * Shard 0 transport
       */
      link: zero,
      /**
       * Slot namespace
       */
      name: 'rooms',
      /**
       * No-op mover
       */
      mover: new EmptyMover(),
      /**
       * Immediate adoption for tests
       */
      settle: 0,
      /**
       * Capture logs quietly
       */
      logger,
    })
    const slots1 = ShardSlots.of({
      /**
       * Shard 1 transport
       */
      link: one,
      /**
       * Slot namespace
       */
      name: 'rooms',
      /**
       * No-op mover
       */
      mover: new EmptyMover(),
      /**
       * Immediate adoption for tests
       */
      settle: 0,
      /**
       * Capture logs quietly
       */
      logger,
    })
    cleanups.push((): void => {
      slots1.close()
      slots0.close()
    })

    await waitUntil(
      (): boolean => slots0.stats.held > 0 && slots1.stats.held > 0,
    )

    const shards = new ShardMap({
      /**
       * Two shard hash map for stale route simulation
       */
      count: 2,
    })
    const candidates = Array.from(
      { length: 500 },
      (_: unknown, index: number): string => `room-${String(index)}`,
    )
    let redirectKey = ''
    await waitUntil((): boolean => {
      redirectKey =
        candidates.find(
          (candidate: string): boolean =>
            slots0.owns(candidate) &&
            slots1.ownerOf(candidate) === 0 &&
            shards.shardOf(candidate) === 1,
        ) ?? ''
      return redirectKey !== ''
    })

    expect<string>(redirectKey).not.toBe('')

    const staleRouter0 = ShardRouter.of({
      /**
       * Shard 0 transport
       */
      link: zero,
      /**
       * Stale static map pointing redirectKey at shard 1
       */
      shards,
      /**
       * Custom prefix isolating this test pair
       */
      topicPrefix: 'test:redirect:',
    })
    const slotRouter1 = ShardRouter.of({
      /**
       * Shard 1 transport
       */
      link: one,
      /**
       * Authoritative slot ownership table
       */
      slots: slots1,
      /**
       * Matching topic prefix
       */
      topicPrefix: 'test:redirect:',
    })
    cleanups.push((): void => {
      slotRouter1.close()
      staleRouter0.close()
    })

    let localHits = 0
    staleRouter0.handle<string, string>(
      'lookup',
      (data: string, _from: number, key: string): string => {
        localHits += 1
        return `resolved:${key}:${data}`
      },
    )
    slotRouter1.handle<string, string>(
      'lookup',
      (data: string, _from: number, key: string): string =>
        `wrong-shard:${key}:${data}`,
    )

    const movedError = await caught(
      staleRouter0.ask<string>(redirectKey, 'lookup', 'ping', {
        /**
         * Disable retries to verify moved rejection
         */
        retries: 0,
      }),
    )
    expect<string>(movedError.message).toBe('Key has moved')

    const requestsBefore = zero.stats.requests
    const redirected = await staleRouter0.ask<string>(
      redirectKey,
      'lookup',
      'ping',
    )
    expect<string>(redirected).toBe(`resolved:${redirectKey}:ping`)
    expect<number>(zero.stats.requests).toBe(requestsBefore + 1)
    expect<number>(localHits).toBe(1)

    const router0 = ShardRouter.of({
      /**
       * Shard 0 transport
       */
      link: zero,
      /**
       * Live slot ownership on shard 0
       */
      slots: slots0,
    })
    const router1 = ShardRouter.of({
      /**
       * Shard 1 transport
       */
      link: one,
      /**
       * Live slot ownership on shard 1
       */
      slots: slots1,
    })
    cleanups.push((): void => {
      router1.close()
      router0.close()
    })

    router0.handle<string, string>(
      'owner',
      (_data: string, _from: number, key: string): string => `0:${key}`,
    )
    router1.handle<string, string>(
      'owner',
      (_data: string, _from: number, key: string): string => `1:${key}`,
    )

    let movingKey = ''
    for (let index = 0; index < 500; index++) {
      const candidate = `zone-${String(index)}`
      if (slots1.owns(candidate) && slots0.ownerOf(candidate) === 1) {
        movingKey = candidate
        break
      }
    }

    expect<string>(movingKey).not.toBe('')
    expect<string>(await router0.ask<string>(movingKey, 'owner', '')).toBe(
      `1:${movingKey}`,
    )

    await slots1.drain(3000)
    await waitUntil((): boolean => slots0.owns(movingKey))

    expect<string>(await router0.ask<string>(movingKey, 'owner', '')).toBe(
      `0:${movingKey}`,
    )
  })

  test('close detaches handlers and listeners and rejects invalid options', async (): Promise<void> => {
    const { zero, one } = await openPair()
    const shards = new ShardMap({
      /**
       * Two shard cluster
       */
      count: 2,
    })

    const router0 = ShardRouter.of({
      /**
       * Shard 0 transport
       */
      link: zero,
      /**
       * Static shard hash map
       */
      shards,
    })
    const router1 = ShardRouter.of({
      /**
       * Shard 1 transport
       */
      link: one,
      /**
       * Static shard hash map
       */
      shards,
    })
    cleanups.push((): void => {
      router0.close()
      router1.close()
    })

    router1.handle<string, string>('ping', (): string => 'pong')
    router1.on<string>('note', (): void => undefined)
    router1.handleScatter<string, string>('all', (): string => 'here')

    expect<boolean>(one.listens('netify:route:send:note')).toBe(true)
    expect<string>(await router0.ask<string>(1, 'ping', '')).toBe('pong')

    router1.close()

    expect<boolean>(one.listens('netify:route:send:note')).toBe(false)
    const detachedError = await caught(router0.ask<string>(1, 'ping', ''))
    expect<string>(detachedError.message).toBe('Topic has no handler')
    expect<() => boolean>((): boolean => router1.send(1, 'note', 'x')).toThrow(
      'Router is closed',
    )

    expect<() => ShardRouter>((): ShardRouter =>
      ShardRouter.of({
        /**
         * Open link without slots or shards
         */
        link: zero,
      }),
    ).toThrow('Exactly one of slots or shards is required')

    expect<() => ShardRouter>((): ShardRouter =>
      ShardRouter.of({
        /**
         * Shard 0 transport
         */
        link: zero,
        /**
         * Static shard hash map
         */
        shards,
        /**
         * Exceeds 32-bit timer limit
         */
        timeout: 2_147_483_648,
      }),
    ).toThrow('Timeout is invalid')

    expect<() => ShardRouter>((): ShardRouter =>
      ShardRouter.of({
        /**
         * Shard 0 transport
         */
        link: zero,
        /**
         * Static shard hash map
         */
        shards,
        /**
         * Exceeds 32-bit timer limit
         */
        retryDelay: 2_147_483_648,
      }),
    ).toThrow('Retry delay is invalid')

    const askTimeoutError = await caught(
      router0.ask<string>(0, 'ping', '', {
        /**
         * Exceeds 32-bit timer limit
         */
        timeout: 2_147_483_648,
      }),
    )
    expect<string>(askTimeoutError.message).toBe('Timeout is invalid')

    const scatterTimeoutError = await caught(
      router0.scatter<string>('all', '', {
        /**
         * Exceeds 32-bit timer limit
         */
        timeout: 2_147_483_648,
      }),
    )
    expect<string>(scatterTimeoutError.message).toBe('Timeout is invalid')
  })

  test('routes numeric keys cleanly under ShardSlots and rejects non-finite wire keys', async (): Promise<void> => {
    const { zero, one } = await openPair()
    const logger = new MemoryLogger()
    const slots0 = ShardSlots.of({
      /**
       * Shard 0 transport
       */
      link: zero,
      /**
       * Slot namespace
       */
      name: 'numeric',
      /**
       * No-op mover
       */
      mover: new EmptyMover(),
      /**
       * Immediate adoption for tests
       */
      settle: 0,
      /**
       * Capture logs quietly
       */
      logger,
    })
    const slots1 = ShardSlots.of({
      /**
       * Shard 1 transport
       */
      link: one,
      /**
       * Slot namespace
       */
      name: 'numeric',
      /**
       * No-op mover
       */
      mover: new EmptyMover(),
      /**
       * Immediate adoption for tests
       */
      settle: 0,
      /**
       * Capture logs quietly
       */
      logger,
    })
    cleanups.push((): void => {
      slots1.close()
      slots0.close()
    })

    await waitUntil(
      (): boolean => slots0.stats.held > 0 && slots1.stats.held > 0,
    )

    const candidates = Array.from(
      { length: 4096 },
      (_: unknown, index: number): number => index,
    )
    let numericKey = -1
    await waitUntil((): boolean => {
      numericKey = candidates.findIndex(
        (candidate: number): boolean =>
          slots0.ownerOf(candidate) === 1 &&
          slots1.owns(candidate) &&
          slots1.ownerOf(String(candidate)) === 0,
      )
      return numericKey >= 0
    })

    const router0 = ShardRouter.of({
      /**
       * Shard 0 transport
       */
      link: zero,
      /**
       * Live slot ownership on shard 0
       */
      slots: slots0,
    })
    const router1 = ShardRouter.of({
      /**
       * Shard 1 transport
       */
      link: one,
      /**
       * Live slot ownership on shard 1
       */
      slots: slots1,
    })
    cleanups.push((): void => {
      router1.close()
      router0.close()
    })

    router1.handle<string, string>(
      'echo',
      (data: string, _from: number, key: string): string => `1:${key}:${data}`,
    )

    const received: string[] = []
    router1.on<string>(
      'note',
      (data: string, _from: number, key: string): void => {
        received.push(`${key}:${data}`)
      },
    )

    const reply = await router0.ask<string>(numericKey, 'echo', 'ok')
    expect<string>(reply).toBe(`1:${String(numericKey)}:ok`)

    expect<boolean>(router0.send(numericKey, 'note', 'hi')).toBe(true)
    await waitUntil((): boolean => received.length === 1)
    expect<string[]>(received).toEqual([`${String(numericKey)}:hi`])

    const nanError = await caught(
      zero.request<unknown>(1, 'netify:route:ask:echo', [Number.NaN, 'x']),
    )
    expect<string>(nanError.message).toBe('Route payload is invalid')

    const infinityError = await caught(
      zero.request<unknown>(1, 'netify:route:ask:echo', [
        Number.POSITIVE_INFINITY,
        'x',
      ]),
    )
    expect<string>(infinityError.message).toBe('Route payload is invalid')
  })

  test('validates remote route replies, stops retries on close and returns false for unmapped send targets', async (): Promise<void> => {
    const { zero, one } = await openPair()
    const shards = new ShardMap({
      /**
       * Four logical shards over two live links
       */
      count: 4,
    })
    const router0 = ShardRouter.of({
      /**
       * Shard 0 transport
       */
      link: zero,
      /**
       * Static shard map wider than connected links
       */
      shards,
      /**
       * Isolated topic prefix
       */
      topicPrefix: 'test:guard:',
      /**
       * Retry delay long enough to close mid-wait
       */
      retryDelay: 80,
      /**
       * Retry attempts for close test
       */
      retries: 2,
    })
    cleanups.push((): void => {
      router0.close()
    })

    expect<boolean>(router0.send(2, 'note', 'unmapped')).toBe(false)

    let malformedReply: unknown = null
    one.handle('test:guard:ask:malformed', (): unknown => malformedReply)
    cleanups.push((): void => {
      one.unhandle('test:guard:ask:malformed')
    })

    const invalidReplies: readonly unknown[] = [
      null,
      ['ok'],
      { ok: 'yes' },
      { ok: false, moved: false, owner: null },
      { ok: false, moved: true, owner: -1 },
      { ok: false, moved: true, owner: 1.5 },
    ]
    for (const candidate of invalidReplies) {
      malformedReply = candidate
      const replyError = await caught(router0.ask<string>(1, 'malformed', null))
      expect<string>(replyError.message).toBe('Route reply is invalid')
    }

    one.handle('test:guard:ask:redirect', (): unknown => ({
      ok: false,
      moved: true,
      owner: null,
    }))
    cleanups.push((): void => {
      one.unhandle('test:guard:ask:redirect')
    })

    const pending = router0.ask<string>(1, 'redirect', null)
    await Bun.sleep(15)
    router0.close()

    const closedError = await caught(pending)
    expect<string>(closedError.message).toBe('Router is closed')
  })
})
