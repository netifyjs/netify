import { afterEach, describe, expect, test } from 'bun:test'

import {
  Bootstrap,
  type ConnectCallOptions,
  type ConnectOptions,
  ServerBootstrap,
  type ServerChannel,
} from '../../../src/tcp/index.ts'
import { Channel, type ChannelSetup } from '../../../src/channel/index.ts'
import {
  ChannelPool,
  type ChannelPoolStats,
} from '../../../src/tcp/pool/index.ts'
import { Shutdown } from '../../../src/shutdown/index.ts'
import { Collector } from '../../fixtures/collector/index.ts'
import { EchoHandler } from '../../fixtures/handlers/index.ts'
import { MemoryLogger } from '../../fixtures/logger/index.ts'
import { caught } from '../../fixtures/rejection/index.ts'
import { FakeTransport } from '../../fixtures/transport/index.ts'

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
 * Active fake channel for deterministic pool tests
 * @param transport optional fake transport
 */
const fakeChannel = (
  transport: FakeTransport = new FakeTransport(),
): Channel => {
  const channel = new Channel(transport, {
    /**
     * Suppresses test console logs
     */
    logger: new MemoryLogger(),
  })
  channel.activate()
  return channel
}

/**
 * Bootstrap whose connect calls are driven directly by tests
 * @class
 */
class ControlledBootstrap extends Bootstrap {
  /**
   * Custom connect handler supplied by the test
   */
  private readonly onConnect: (
    address: ConnectOptions,
    signal: AbortSignal | undefined,
  ) => Promise<Channel>

  /**
   * @param onConnect produces or holds each dialled channel
   */
  public constructor(
    onConnect: (
      address: ConnectOptions,
      signal: AbortSignal | undefined,
    ) => Promise<Channel>,
  ) {
    super()
    this.onConnect = onConnect
  }

  /**
   * Forwards the dial address and abort signal to the test hook
   * @param address target address
   * @param options per-call dial options
   */
  public override connect(
    address: ConnectOptions,
    options: ConnectCallOptions | ChannelSetup | null = null,
  ): Promise<Channel> {
    const signal = typeof options === 'function' ? undefined : options?.signal
    return this.onConnect(address, signal)
  }
}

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
    while (server.connections < 1) await Bun.sleep(1)

    const original = server.channels[0]
    healthy = false
    pool.release(first)
    healthy = true

    const replacement = await waiterForUnhealthy
    expect<number>(replacement.id).not.toBe(first.id)
    expect<number>(pool.stats.destroyed).toBe(1)

    pool.release(replacement)
    while (server.connections !== 1 || server.channels[0] === original) {
      await Bun.sleep(1)
    }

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

  test('aborts in-flight dials on close, drain and timeout, and pumps waiters after dial failure', async (): Promise<void> => {
    const signals: AbortSignal[] = []
    const hangingBootstrap = new ControlledBootstrap(
      (
        _address: ConnectOptions,
        signal: AbortSignal | undefined,
      ): Promise<Channel> => {
        if (signal !== undefined) signals.push(signal)

        const pending = Promise.withResolvers<Channel>()
        signal?.addEventListener(
          'abort',
          (): void => {
            pending.reject(new Error('Connect aborted'))
          },
          {
            /**
             * Fires at most once
             */
            once: true,
          },
        )
        return pending.promise
      },
    )

    const closePool = ChannelPool.of({
      /**
       * Controlled client bootstrap
       */
      bootstrap: hangingBootstrap,
      /**
       * Dummy target address
       */
      address: { hostname, port: 1 },
      /**
       * Single connection slot
       */
      max: 1,
      /**
       * Disable timeout so close triggers the abort
       */
      acquireTimeout: 0,
    })
    pools.push(closePool)

    const pendingAcquire = closePool.acquire()
    expect<number>(signals.length).toBe(1)
    expect<boolean>(signals[0]?.aborted ?? false).toBe(false)

    await closePool.close()
    expect<boolean>(signals[0]?.aborted ?? false).toBe(true)
    expect<string>((await caught(pendingAcquire)).message).toBe(
      'Pool is closed',
    )
    expect<number>(closePool.stats.connecting).toBe(0)

    const drainPool = ChannelPool.of({
      /**
       * Controlled client bootstrap
       */
      bootstrap: hangingBootstrap,
      /**
       * Dummy target address
       */
      address: { hostname, port: 1 },
      /**
       * Warm one idle connection
       */
      min: 1,
      /**
       * Single connection slot
       */
      max: 1,
      /**
       * Disable timeout so drain triggers the abort
       */
      acquireTimeout: 0,
    })
    pools.push(drainPool)

    const warming = drainPool.warm()
    expect<number>(signals.length).toBe(2)

    await drainPool.drain()
    expect<boolean>(signals[1]?.aborted ?? false).toBe(true)
    expect<string>((await caught(warming)).message).toBe('Connect aborted')

    let dialAttempt = 0
    const recoverySignals: AbortSignal[] = []
    const recoveryBootstrap = new ControlledBootstrap(
      async (
        _address: ConnectOptions,
        signal: AbortSignal | undefined,
      ): Promise<Channel> => {
        dialAttempt += 1
        if (signal !== undefined) recoverySignals.push(signal)
        if (dialAttempt === 1) return fakeChannel()

        if (dialAttempt === 2) {
          const hanging = Promise.withResolvers<Channel>()
          signal?.addEventListener(
            'abort',
            (): void => {
              hanging.reject(new Error('Connect aborted'))
            },
            {
              /**
               * Fires at most once
               */
              once: true,
            },
          )
          return await hanging.promise
        }

        return fakeChannel()
      },
    )

    const recoveryPool = ChannelPool.of({
      /**
       * Controlled client bootstrap
       */
      bootstrap: recoveryBootstrap,
      /**
       * Dummy target address
       */
      address: { hostname, port: 1 },
      /**
       * Single connection slot
       */
      max: 1,
      /**
       * Short timeout applied to background waiter dials
       */
      acquireTimeout: 40,
    })
    pools.push(recoveryPool)

    const initial = await recoveryPool.acquire()
    const firstWaiter = recoveryPool.acquire({
      /**
       * Long waiter budget so the background dial timeout settles it
       */
      timeout: 2000,
    })
    const secondWaiter = recoveryPool.acquire({
      /**
       * Long waiter budget so it receives the pumped replacement dial
       */
      timeout: 2000,
    })

    recoveryPool.discard(initial)
    expect<string>((await caught(firstWaiter)).message).toBe('Connect aborted')
    expect<boolean>(recoverySignals[1]?.aborted ?? false).toBe(true)

    const rescued = await secondWaiter
    expect<boolean>(rescued.isActive).toBe(true)
    recoveryPool.release(rescued)

    let idleAttempt = 0
    const idleDial = Promise.withResolvers<Channel>()
    const idleRecoveryBootstrap = new ControlledBootstrap(
      (): Promise<Channel> => {
        idleAttempt += 1
        if (idleAttempt === 1) return idleDial.promise
        return Promise.resolve<Channel>(fakeChannel())
      },
    )
    const idleRecoveryPool = ChannelPool.of({
      /**
       * Controlled client bootstrap
       */
      bootstrap: idleRecoveryBootstrap,
      /**
       * Dummy target address
       */
      address: { hostname, port: 1 },
      /**
       * One warm slot
       */
      min: 1,
      /**
       * Single connection slot
       */
      max: 1,
      /**
       * Disable timeout
       */
      acquireTimeout: 0,
    })
    pools.push(idleRecoveryPool)

    const warmCall = idleRecoveryPool.warm()
    const waiterDuringWarm = idleRecoveryPool.acquire()
    idleDial.reject(new Error('Upstream failed'))

    expect<string>((await caught(warmCall)).message).toBe('Upstream failed')
    const afterIdleFailure = await waiterDuringWarm
    expect<boolean>(afterIdleFailure.isActive).toBe(true)
    idleRecoveryPool.release(afterIdleFailure)
  })

  test('compacts waiter and idle tombstones and handles rejected channel closes', async (): Promise<void> => {
    const bootstrap = new ControlledBootstrap((): Promise<Channel> => {
      return Promise.resolve<Channel>(fakeChannel())
    })
    const pool = ChannelPool.of({
      /**
       * Controlled client bootstrap
       */
      bootstrap,
      /**
       * Dummy target address
       */
      address: { hostname, port: 1 },
      /**
       * Keep one idle slot without idle eviction
       */
      min: 1,
      /**
       * Single connection slot
       */
      max: 1,
      /**
       * Unlimited waiter timeout so sweepWaiters never runs
       */
      acquireTimeout: 0,
      /**
       * Disable idle eviction so sweepIdle never runs
       */
      idleTimeout: 0,
    })
    pools.push(pool)

    const held = await pool.acquire()
    for (let index = 0; index < 40; index++) {
      const controller = new AbortController()
      const waiting = pool.acquire({
        /**
         * No timer
         */
        timeout: 0,
        /**
         * Aborted right after queueing
         */
        signal: controller.signal,
      })
      controller.abort(new Error('cancelled'))
      await caught(waiting)
    }

    const queues = pool as unknown as {
      readonly waiters: { readonly length: number }
      readonly idle: {
        readonly channels: { readonly length: number }
        readonly timestamps: { readonly length: number }
      }
    }
    expect<number>(queues.waiters.length).toBeLessThanOrEqual(16)
    expect<number>(pool.stats.waiting).toBe(0)

    pool.release(held)
    for (let index = 0; index < 40; index++) {
      const channel = await pool.acquire()
      pool.release(channel)
      await channel.close()
      await Bun.sleep(0)
    }

    expect<number>(queues.idle.channels.length).toBeLessThanOrEqual(18)
    expect<number>(queues.idle.timestamps.length).toBe(
      queues.idle.channels.length,
    )

    const unhandled: unknown[] = []
    const onUnhandled = (reason: unknown): void => {
      unhandled.push(reason)
    }
    process.on('unhandledRejection', onUnhandled)
    try {
      const broken = await pool.acquire()
      const closeError = new Error('Close failed')
      broken.close = (): Promise<void> => Promise.reject<never>(closeError)
      pool.discard(broken)
      await Bun.sleep(10)
      await pool.close()
    } finally {
      process.off('unhandledRejection', onUnhandled)
    }

    expect<unknown[]>(unhandled).toEqual([])
  })

  test('keeps trying to get back to min after dials fail', async (): Promise<void> => {
    let dials = 0
    let isUp = true
    const pool = ChannelPool.of({
      bootstrap: new ControlledBootstrap((): Promise<Channel> => {
        dials += 1
        return isUp
          ? Promise.resolve<Channel>(fakeChannel())
          : Promise.reject<Channel>(new Error('Connection refused'))
      }),
      address: { hostname, port: 1 },
      min: 2,
      max: 4,
    })
    pools.push(pool)
    await pool.warm()

    isUp = false
    const channel = await pool.acquire()
    pool.discard(channel)
    await Bun.sleep(400)
    const tried = dials - 2
    isUp = true
    await Bun.sleep(700)
    const { idle } = pool.stats

    isUp = false
    pool.discard(await pool.acquire())
    await Bun.sleep(20)
    await pool.close()
    const last = dials
    await Bun.sleep(300)

    expect<number>(tried).toBeGreaterThan(1)
    expect<number>(tried).toBeLessThan(6)
    expect<number>(idle).toBe(2)
    expect<number>(dials).toBe(last)
  })
})
