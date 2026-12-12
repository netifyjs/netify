import { afterEach, describe, expect, test } from 'bun:test'

import {
  Bootstrap,
  ServerBootstrap,
  type ServerChannel,
} from '../../src/bootstrap/index.ts'
import type { Channel } from '../../src/channel/index.ts'
import { ChannelPool, type ChannelPoolStats } from '../../src/pool/index.ts'
import { Shutdown } from '../../src/shutdown/index.ts'
import { Collector } from '../fixtures/collector/index.ts'
import { EchoHandler } from '../fixtures/handlers/index.ts'
import { MemoryLogger } from '../fixtures/logger/index.ts'
import { caught } from '../fixtures/rejection/index.ts'

const hostname = '127.0.0.1'
const servers: ServerChannel[] = []
const pools: ChannelPool[] = []

/**
 * Starts a local TCP echo server registered for teardown
 */
const startEchoServer = async (): Promise<ServerChannel> => {
  const server = await new ServerBootstrap()
    .childHandler((channel: Channel): void => {
      channel.pipeline.addLast<EchoHandler>('echo', new EchoHandler())
    })
    .bind({
      /**
       * Local loopback interface
       */
      hostname,
      /**
       * Ephemeral port
       */
      port: 0,
    })

  servers.push(server)
  return server
}

/**
 * Builds a client bootstrap with a collector attached to each channel
 */
const clientBootstrap = (): Bootstrap =>
  new Bootstrap()
    .options({
      /**
       * Suppresses test console logs
       */
      logger: new MemoryLogger(),
    })
    .handler((channel: Channel): void => {
      channel.pipeline.addLast<Collector>('collector', new Collector())
    })

/**
 * Sends text over a pooled channel and reads the echo back
 * @param channel leased channel with a collector handler
 * @param text payload to send
 */
const echo = (channel: Channel, text: string): Promise<string> => {
  const collector = channel.pipeline.get('collector')
  if (!(collector instanceof Collector)) throw new Error('Collector is missing')

  channel.writeAndFlush(new TextEncoder().encode(text))
  return collector.text(text.length)
}

afterEach(async (): Promise<void> => {
  await Promise.allSettled<unknown>(
    pools.splice(0).map((pool: ChannelPool): Promise<void> => pool.close()),
  )
  await Promise.allSettled<unknown>(
    servers
      .splice(0)
      .map((server: ServerChannel): Promise<void> => server.close()),
  )
})

describe('ChannelPool', (): void => {
  test('reuses idle channels, enforces max concurrency and queues waiters in FIFO order', async (): Promise<void> => {
    const server = await startEchoServer()
    const pool = ChannelPool.of({
      /**
       * Outbound client builder
       */
      bootstrap: clientBootstrap(),
      /**
       * Local echo server address
       */
      address: { hostname, port: server.port },
      /**
       * Cap at two concurrent connections
       */
      max: 2,
    })
    pools.push(pool)

    const first = await pool.acquire()
    const second = await pool.acquire()

    expect<string>(await echo(first, 'one')).toBe('one')
    expect<string>(await echo(second, 'two')).toBe('two')
    expect<ChannelPoolStats>(pool.stats).toEqual({
      total: 2,
      idle: 0,
      leased: 2,
      connecting: 0,
      waiting: 0,
      created: 2,
      destroyed: 0,
      timeouts: 0,
    })

    const order: string[] = []
    const waiterOne = pool.acquire().then((channel: Channel): Channel => {
      order.push('first')
      return channel
    })
    const waiterTwo = pool.acquire().then((channel: Channel): Channel => {
      order.push('second')
      return channel
    })
    expect<number>(pool.stats.waiting).toBe(2)

    pool.release(first)
    const handedOne = await waiterOne
    expect<number>(handedOne.id).toBe(first.id)
    expect<number>(pool.stats.waiting).toBe(1)

    pool.release(second)
    const handedTwo = await waiterTwo
    expect<number>(handedTwo.id).toBe(second.id)
    expect<string[]>(order).toEqual(['first', 'second'])

    pool.release(handedOne)
    pool.release(handedOne)
    pool.release(handedTwo)

    expect<ChannelPoolStats>(pool.stats).toEqual({
      total: 2,
      idle: 2,
      leased: 0,
      connecting: 0,
      waiting: 0,
      created: 2,
      destroyed: 0,
      timeouts: 0,
    })

    const reused = await pool.acquire()
    expect<number>(reused.id).toBe(first.id)
    expect<number>(pool.stats.created).toBe(2)
    pool.release(reused)
  })

  test('rejects waiters on timeout, AbortSignal, maxWaiters overflow and invalid options', async (): Promise<void> => {
    const server = await startEchoServer()
    const bootstrap = clientBootstrap()
    const address = { hostname, port: server.port }

    expect<() => ChannelPool>((): ChannelPool =>
      ChannelPool.of({
        /**
         * Client bootstrap
         */
        bootstrap,
        /**
         * Target address
         */
        address,
        /**
         * Invalid max below one
         */
        max: 0,
      }),
    ).toThrow(RangeError)
    expect<() => ChannelPool>((): ChannelPool =>
      ChannelPool.of({
        /**
         * Client bootstrap
         */
        bootstrap,
        /**
         * Target address
         */
        address,
        /**
         * Min exceeding max
         */
        min: 3,
        /**
         * Max size
         */
        max: 2,
      }),
    ).toThrow(RangeError)
    expect<() => ChannelPool>((): ChannelPool =>
      ChannelPool.of({
        /**
         * Client bootstrap
         */
        bootstrap,
        /**
         * Target address
         */
        address,
        /**
         * Max size
         */
        max: 1,
        /**
         * Negative acquire timeout
         */
        acquireTimeout: -1,
      }),
    ).toThrow(RangeError)

    const pool = ChannelPool.of({
      /**
       * Client bootstrap
       */
      bootstrap,
      /**
       * Target address
       */
      address,
      /**
       * Single connection limit
       */
      max: 1,
      /**
       * Queue cap of two waiters
       */
      maxWaiters: 2,
      /**
       * Default timeout overridden per call
       */
      acquireTimeout: 5000,
    })
    pools.push(pool)

    const held = await pool.acquire()

    const preAborted = new AbortController()
    preAborted.abort(new Error('stopped'))
    const preError = await caught(
      pool.acquire({
        /**
         * Already aborted signal
         */
        signal: preAborted.signal,
      }),
    )
    expect<string>(preError.message).toBe('Acquire aborted')

    const timedOut = await caught(
      pool.acquire({
        /**
         * Short per-call timeout
         */
        timeout: 40,
      }),
    )
    expect<string>(timedOut.message).toBe('Acquire timed out')
    expect<number>(pool.stats.timeouts).toBe(1)

    const controller = new AbortController()
    const aborting = pool.acquire({
      /**
       * Signal aborted while queued
       */
      signal: controller.signal,
    })
    const queued = pool.acquire()
    const overflow = await caught(pool.acquire())
    expect<string>(overflow.message).toBe('Pool is full')

    controller.abort(new Error('cancelled'))
    const abortedError = await caught(aborting)
    expect<string>(abortedError.message).toBe('Acquire aborted')
    expect<number>(pool.stats.waiting).toBe(1)

    pool.release(held)
    const received = await queued
    expect<number>(received.id).toBe(held.id)
    pool.release(received)
  })

  test('discards unhealthy channels, recovers slots on remote close and evicts idle channels above min', async (): Promise<void> => {
    const server = await startEchoServer()
    let healthy = true
    const pool = ChannelPool.of({
      /**
       * Client bootstrap
       */
      bootstrap: clientBootstrap(),
      /**
       * Target address
       */
      address: { hostname, port: server.port },
      /**
       * Single slot for deterministic recovery
       */
      max: 1,
      /**
       * Controlled health check
       * @param channel candidate channel
       */
      healthCheck: (channel: Channel): boolean => healthy && channel.isActive,
    })
    pools.push(pool)

    const first = await pool.acquire()
    const waiterForUnhealthy = pool.acquire()
    healthy = false
    pool.release(first)
    healthy = true

    const replacement = await waiterForUnhealthy
    expect<number>(replacement.id).not.toBe(first.id)
    expect<number>(pool.stats.destroyed).toBe(1)

    pool.release(replacement)
    while (server.connections < 1) await Bun.sleep(1)

    const serverChild = server.channels[0]
    if (serverChild === undefined) throw new Error('Expected accepted child')

    await serverChild.close()
    await replacement.closed
    await Bun.sleep(5)
    expect<number>(pool.stats.idle).toBe(0)
    expect<number>(pool.stats.total).toBe(0)
    expect<number>(pool.stats.destroyed).toBe(2)

    const fresh = await pool.acquire()
    const waiterAfterDiscard = pool.acquire()
    pool.discard(fresh)
    const afterDiscard = await waiterAfterDiscard
    expect<number>(afterDiscard.id).not.toBe(fresh.id)
    pool.release(afterDiscard)

    const idlePool = ChannelPool.of({
      /**
       * Client bootstrap
       */
      bootstrap: clientBootstrap(),
      /**
       * Target address
       */
      address: { hostname, port: server.port },
      /**
       * Retain at least one idle channel
       */
      min: 1,
      /**
       * Allow up to three channels
       */
      max: 3,
      /**
       * Evict surplus idle channels quickly
       */
      idleTimeout: 50,
    })
    pools.push(idlePool)

    const a = await idlePool.acquire()
    const b = await idlePool.acquire()
    idlePool.release(a)
    idlePool.release(b)
    expect<number>(idlePool.stats.idle).toBe(2)

    await Bun.sleep(110)
    expect<number>(idlePool.stats.idle).toBe(1)
    expect<number>(idlePool.stats.total).toBe(1)
    expect<number>(idlePool.stats.destroyed).toBe(1)
  })

  test('supports withChannel, warm, drain, close and Shutdown.watch', async (): Promise<void> => {
    const server = await startEchoServer()
    const pool = ChannelPool.of({
      /**
       * Client bootstrap
       */
      bootstrap: clientBootstrap(),
      /**
       * Target address
       */
      address: { hostname, port: server.port },
      /**
       * Warm two connections
       */
      min: 2,
      /**
       * Up to three connections
       */
      max: 3,
    })
    pools.push(pool)

    await pool.warm()
    expect<number>(pool.stats.idle).toBe(2)
    expect<number>(pool.stats.created).toBe(2)

    const reply = await pool.withChannel<string>(
      (channel: Channel): Promise<string> => echo(channel, 'work'),
    )
    expect<string>(reply).toBe('work')
    expect<number>(pool.stats.idle).toBe(2)

    const closedDuringTask = await caught(
      pool.withChannel<undefined>(
        async (channel: Channel): Promise<undefined> => {
          await channel.close()
          throw new Error('task failed')
        },
      ),
    )
    expect<string>(closedDuringTask.message).toBe('task failed')
    expect<number>(pool.stats.leased).toBe(0)

    const leased = await pool.acquire()
    const draining = pool.drain({
      /**
       * Generous budget for release
       */
      timeout: 1000,
    })

    expect<boolean>(pool.isClosed).toBe(true)
    const closedAcquire = await caught(pool.acquire())
    expect<string>(closedAcquire.message).toBe('Pool is closed')

    await Bun.sleep(15)
    pool.release(leased)
    await draining
    expect<number>(pool.stats.total).toBe(0)

    const watchedPool = ChannelPool.of({
      /**
       * Client bootstrap
       */
      bootstrap: clientBootstrap(),
      /**
       * Target address
       */
      address: { hostname, port: server.port },
      /**
       * Two connections max
       */
      max: 2,
    })
    pools.push(watchedPool)

    const stuck = await watchedPool.acquire()
    const shutdown = Shutdown.watch([watchedPool], {
      /**
       * Short budget forcing closure of stuck leased channel
       */
      timeout: 40,
      /**
       * Signal used for watching
       */
      signals: ['SIGUSR2'],
    })

    await shutdown.run()
    expect<boolean>(watchedPool.isClosed).toBe(true)
    expect<boolean>(stuck.isActive).toBe(false)
    expect<number>(watchedPool.stats.total).toBe(0)
  })
})
