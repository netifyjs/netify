import { afterEach, describe, expect, test } from 'bun:test'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { Bootstrap } from '../../src/tcp/client/index.ts'
import type { ServerChannel } from '../../src/tcp/listener/index.ts'
import { ServerBootstrap } from '../../src/tcp/server/index.ts'
import type { Channel } from '../../src/channel/index.ts'
import { InboundHandlerAdapter } from '../../src/channel/handler/inbound/index.ts'
import { MetricsHandler } from '../../src/handler/metrics/index.ts'
import { EventLoopMonitor } from '../../src/handler/overload/index.ts'
import { ChannelPool } from '../../src/tcp/pool/index.ts'
import { ProbeServer } from '../../src/probe/index.ts'
import { ShardLink } from '../../src/shard/link/index.ts'
import { Shutdown } from '../../src/shutdown/index.ts'
import { Roster } from '../fixtures/roster/index.ts'
import { LocalShards } from '../fixtures/shards/index.ts'

/**
 * Empty handler keeping accepted sockets open
 * @class
 */
class SilentHandler extends InboundHandlerAdapter<unknown> {
  /**
   * Accepts inbound data without replying
   */
  public override channelRead(): void {
    return
  }
}

/**
 * Parsed JSON response body from readiness and liveness endpoints
 */
type ProbeBody = {
  /**
   * Overall health status
   */
  readonly status: string

  /**
   * Per-check readiness outcomes
   */
  readonly checks?: Readonly<Record<string, boolean>>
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
 * Opens an idle TCP server on an ephemeral loopback port
 */
async function openServer(): Promise<ServerChannel> {
  const server = await new ServerBootstrap()
    .childHandler((channel: Channel): void => {
      channel.pipeline.addLast<SilentHandler>('silent', new SilentHandler())
    })
    .bind({
      /**
       * Loopback interface
       */
      hostname: '127.0.0.1',
      /**
       * Ephemeral port
       */
      port: 0,
    })
  cleanups.push((): Promise<void> => server.close())
  return server
}

describe('ProbeServer', (): void => {
  test('serves livez, HEAD, query strings, 405 and 404', async (): Promise<void> => {
    const probe = await ProbeServer.start({
      /**
       * Ephemeral port
       */
      port: 0,
    })
    cleanups.push((): Promise<void> => probe.close())

    expect<string>(probe.hostname).toBe('127.0.0.1')
    expect<number>(probe.port).toBeGreaterThan(0)
    expect<boolean>(probe.isOpen).toBe(true)

    const base = `http://127.0.0.1:${String(probe.port)}`

    const live = await fetch(`${base}/livez?verbose=1`)
    expect<number>(live.status).toBe(200)
    expect<string | null>(live.headers.get('content-type')).toBe(
      'application/json',
    )
    const liveBody = await live.text()
    expect<string>(liveBody).toBe('{"status":"ok"}\n')

    const head = await fetch(`${base}/livez`, {
      /**
       * HEAD omits body bytes
       */
      method: 'HEAD',
    })
    expect<number>(head.status).toBe(200)
    expect<string | null>(head.headers.get('content-length')).toBe(
      String(Buffer.byteLength(liveBody, 'utf8')),
    )
    expect<string>(await head.text()).toBe('')

    const post = await fetch(`${base}/livez`, {
      /**
       * Disallowed HTTP method
       */
      method: 'POST',
    })
    expect<number>(post.status).toBe(405)
    expect<string | null>(post.headers.get('allow')).toBe('GET, HEAD')

    const missing = await fetch(`${base}/unknown`)
    expect<number>(missing.status).toBe(404)

    const noMetrics = await fetch(`${base}/metrics`)
    expect<number>(noMetrics.status).toBe(404)
  })

  test('reports readiness across servers, monitors, links and custom checks', async (): Promise<void> => {
    const server = await openServer()
    const monitor = new EventLoopMonitor({
      /**
       * Overload threshold in milliseconds
       */
      maxLagMs: 50,
      /**
       * Immediate smoothing for deterministic transitions
       */
      smoothing: 1,
    })
    const folder = mkdtempSync(join(tmpdir(), 'netify-probe-'))
    folders.push(folder)
    const link = await ShardLink.open({
      /**
       * Local shard id
       */
      id: 0,
      /**
       * Single shard socket list
       */
      peers: [{ unix: join(folder, 'shard-0.sock') }],
    })
    cleanups.push((): Promise<void> => link.close())

    let databaseHealthy = true
    const probe = await ProbeServer.start({
      /**
       * Ephemeral port
       */
      port: 0,
      /**
       * Watched servers
       */
      servers: [server],
      /**
       * Watched event loop monitors
       */
      monitors: [monitor],
      /**
       * Watched shard links
       */
      links: [link],
      /**
       * Custom readiness checks
       */
      checks: {
        /**
         * Async custom check toggled by the test
         */
        database: async (): Promise<boolean> => {
          await Bun.sleep(5)
          return databaseHealthy
        },
        /**
         * Synchronous custom check
         */
        cache: (): boolean => true,
      },
    })
    cleanups.push((): Promise<void> => probe.close())

    const url = `http://127.0.0.1:${String(probe.port)}/readyz`

    const initial = await fetch(url)
    expect<number>(initial.status).toBe(200)
    const initialBody = (await initial.json()) as ProbeBody
    expect<ProbeBody>(initialBody).toEqual({
      status: 'ok',
      checks: {
        servers: true,
        monitors: true,
        links: true,
        database: true,
        cache: true,
      },
    })

    monitor.recordSample(80)
    const overloaded = await fetch(url)
    expect<number>(overloaded.status).toBe(503)
    const overloadedBody = (await overloaded.json()) as ProbeBody
    expect<string>(overloadedBody.status).toBe('unready')
    expect<boolean | undefined>(overloadedBody.checks?.['monitors']).toBe(false)

    monitor.recordSample(0)
    monitor.recordSample(0)
    monitor.recordSample(0)
    monitor.recordSample(0)
    expect<boolean>(monitor.isOverloaded).toBe(false)

    databaseHealthy = false
    const failingCheck = await fetch(url)
    expect<number>(failingCheck.status).toBe(503)
    const failingBody = (await failingCheck.json()) as ProbeBody
    expect<boolean | undefined>(failingBody.checks?.['database']).toBe(false)
    databaseHealthy = true

    const client = await new Bootstrap()
      .handler((channel: Channel): void => {
        channel.pipeline.addLast<SilentHandler>('silent', new SilentHandler())
      })
      .connect({
        /**
         * Loopback host
         */
        hostname: '127.0.0.1',
        /**
         * Server port
         */
        port: server.port,
      })
    cleanups.push((): Promise<void> => client.close())

    const draining = server.drain({
      /**
       * Keep drain active long enough to observe
       */
      timeout: 500,
    })
    const whileDraining = await fetch(url)
    expect<number>(whileDraining.status).toBe(503)
    const drainingBody = (await whileDraining.json()) as ProbeBody
    expect<boolean | undefined>(drainingBody.checks?.['servers']).toBe(false)

    await client.close()
    await draining

    await link.close()
    const afterLinkClose = await fetch(url)
    expect<number>(afterLinkClose.status).toBe(503)
    const closedLinkBody = (await afterLinkClose.json()) as ProbeBody
    expect<boolean | undefined>(closedLinkBody.checks?.['links']).toBe(false)
  })

  test('is not ready once a link lost its place', async (): Promise<void> => {
    const shards = new LocalShards(1)
    cleanups.push((): Promise<void> => shards.close())
    const roster = new Roster(shards.peers, [0], 150)
    const link = await shards.join(0, roster)
    const probe = await ProbeServer.start({ port: 0, links: [link] })
    cleanups.push((): Promise<void> => probe.close())

    const url = `http://127.0.0.1:${String(probe.port)}/readyz`
    const before = await fetch(url)
    roster.listed = []
    await LocalShards.until((): boolean => link.members.isFenced)
    const after = await fetch(url)

    expect<boolean>(link.members.isFenced).toBe(true)
    expect<number[]>([before.status, after.status]).toEqual([200, 503])
  })

  test('bounds throwing, rejecting and hung custom checks by checkTimeout', async (): Promise<void> => {
    const probe = await ProbeServer.start({
      /**
       * Ephemeral port
       */
      port: 0,
      /**
       * Short timeout for hung checks
       */
      checkTimeout: 40,
      /**
       * Faulty readiness checks
       */
      checks: {
        /**
         * Throws synchronously
         */
        syncThrow: (): boolean => {
          throw new Error('Sync failure')
        },
        /**
         * Rejects asynchronously
         */
        asyncReject: (): Promise<boolean> =>
          Promise.reject<boolean>(new Error('Async failure')),
        /**
         * Never settles before checkTimeout
         */
        hung: (): Promise<boolean> =>
          new Promise<boolean>((): void => undefined),
        /**
         * Still passes alongside failing checks
         */
        healthy: (): boolean => true,
      },
    })
    cleanups.push((): Promise<void> => probe.close())

    const startedAt = performance.now()
    const response = await fetch(
      `http://127.0.0.1:${String(probe.port)}/readyz`,
    )
    const elapsed = performance.now() - startedAt

    expect<number>(response.status).toBe(503)
    expect<number>(elapsed).toBeLessThan(400)
    const body = (await response.json()) as ProbeBody
    expect<ProbeBody>(body).toEqual({
      status: 'unready',
      checks: {
        syncThrow: false,
        asyncReject: false,
        hung: false,
        healthy: true,
      },
    })
  })

  test('exports Prometheus metrics for handler, monitors and channel pools', async (): Promise<void> => {
    const server = await openServer()
    const metrics = new MetricsHandler()
    const monitor = new EventLoopMonitor({
      /**
       * Overload threshold in milliseconds
       */
      maxLagMs: 100,
    })
    monitor.recordSample(12)

    const pool = ChannelPool.of({
      /**
       * Client bootstrap for pooled connections
       */
      bootstrap: new Bootstrap().handler((channel: Channel): void => {
        channel.pipeline.addLast<SilentHandler>('silent', new SilentHandler())
      }),
      /**
       * Target TCP server
       */
      address: {
        /**
         * Loopback interface
         */
        hostname: '127.0.0.1',
        /**
         * Server port
         */
        port: server.port,
      },
      /**
       * Maximum pool size
       */
      max: 2,
    })
    cleanups.push((): Promise<void> => pool.close())

    const leased = await pool.acquire()
    const probe = await ProbeServer.start({
      /**
       * Ephemeral port
       */
      port: 0,
      /**
       * Pipeline metrics handler
       */
      metrics,
      /**
       * Watched event loop monitor
       */
      monitors: [monitor],
      /**
       * Exported channel pool
       */
      pools: [pool],
      /**
       * Custom prefix and static labels
       */
      prometheus: {
        /**
         * Custom metric prefix
         */
        prefix: 'game',
        /**
         * Static labels attached to every line
         */
        labels: {
          /**
           * Shard identifier
           */
          shard: '0',
        },
      },
    })
    cleanups.push((): Promise<void> => probe.close())

    const response = await fetch(
      `http://127.0.0.1:${String(probe.port)}/metrics`,
    )
    expect<number>(response.status).toBe(200)
    expect<string | null>(response.headers.get('content-type')).toBe(
      'text/plain; version=0.0.4; charset=utf-8',
    )

    const text = await response.text()
    expect<string>(text).toContain('game_connections{shard="0"} 0')
    expect<string>(text).toContain('game_event_loop_lag_ms{shard="0"} 12')
    expect<string>(text).toContain('game_overloaded{shard="0"} 0')
    expect<string>(text).toContain('game_pool_total{shard="0"} 1')
    expect<string>(text).toContain('game_pool_idle{shard="0"} 0')
    expect<string>(text).toContain('game_pool_leased{shard="0"} 1')
    expect<string>(text).toContain('game_pool_waiting{shard="0"} 0')

    pool.release(leased)
  })

  test('closes cleanly via Shutdown.watch and rejects invalid options', async (): Promise<void> => {
    const probe = await ProbeServer.start({
      /**
       * Ephemeral port
       */
      port: 0,
    })
    const shutdown = Shutdown.watch([probe], {
      /**
       * Isolated test signal
       */
      signals: ['SIGUSR2'],
    })

    await shutdown.run()
    expect<boolean>(probe.isOpen).toBe(false)

    const badPort = await caught(
      ProbeServer.start({
        /**
         * Out-of-range port
         */
        port: 70000,
      }),
    )
    expect<string>(badPort.message).toBe('Port is invalid')

    const badTimeout = await caught(
      ProbeServer.start({
        /**
         * Valid port
         */
        port: 0,
        /**
         * Invalid zero timeout
         */
        checkTimeout: 0,
      }),
    )
    expect<string>(badTimeout.message).toBe('Check timeout is invalid')

    const badPath = await caught(
      ProbeServer.start({
        /**
         * Valid port
         */
        port: 0,
        /**
         * Missing leading slash
         */
        livePath: 'livez',
      }),
    )
    expect<string>(badPath.message).toBe('Path is invalid')

    const badChecks = Object.defineProperty(
      Object.create(null) as Record<string, () => boolean>,
      '__proto__',
      {
        /**
         * Test predicate
         */
        value: (): boolean => true,
        /**
         * Included in Object.keys
         */
        enumerable: true,
      },
    )
    const badCheckName = await caught(
      ProbeServer.start({
        /**
         * Valid port
         */
        port: 0,
        /**
         * Forbidden check key
         */
        checks: badChecks,
      }),
    )
    expect<string>(badCheckName.message).toBe('Check name is invalid')

    const largeTimeout = await caught(
      ProbeServer.start({
        /**
         * Valid port
         */
        port: 0,
        /**
         * Exceeds 32-bit timer limit
         */
        checkTimeout: 2_147_483_648,
      }),
    )
    expect<string>(largeTimeout.message).toBe('Check timeout is invalid')

    for (const reserved of ['servers', 'monitors', 'links']) {
      const reservedError = await caught(
        ProbeServer.start({
          /**
           * Valid port
           */
          port: 0,
          /**
           * Collides with built-in readiness key
           */
          checks: {
            [reserved]: (): boolean => true,
          },
        }),
      )
      expect<string>(reservedError.message).toBe('Check name is invalid')
    }
  })

  test('coerces non-boolean check returns and supports custom thenables safely', async (): Promise<void> => {
    const throwingThen = Object.defineProperty({}, 'then', {
      /**
       * Raises on then property access
       */
      get(): unknown {
        throw new Error('Then getter failed')
      },
    })
    const probe = await ProbeServer.start({
      /**
       * Ephemeral port
       */
      port: 0,
      /**
       * Checks exercising non-boolean and thenable returns
       */
      checks: {
        /**
         * Returns undefined at runtime
         */
        nothing: ((): unknown => undefined) as () => boolean,
        /**
         * Returns a truthy string at runtime
         */
        truthyString: ((): unknown => 'yes') as () => boolean,
        /**
         * Resolves a truthy non-boolean value
         */
        resolvedTruthy: ((): Promise<unknown> =>
          Promise.resolve<string>('yes')) as unknown as () => Promise<boolean>,
        /**
         * Returns a custom thenable resolving true
         */
        customThenableTrue: ((): PromiseLike<boolean> => ({
          then<TResult1 = boolean>(
            onfulfilled?:
              ((value: boolean) => TResult1 | PromiseLike<TResult1>) | null,
          ): PromiseLike<TResult1> {
            return Promise.resolve<TResult1>(
              onfulfilled ? onfulfilled(true) : (true as unknown as TResult1),
            )
          },
        })) as unknown as () => Promise<boolean>,
        /**
         * Returns a custom thenable resolving a non-boolean
         */
        customThenableString: ((): PromiseLike<unknown> => ({
          then<TResult1 = unknown>(
            onfulfilled?:
              ((value: unknown) => TResult1 | PromiseLike<TResult1>) | null,
          ): PromiseLike<TResult1> {
            return Promise.resolve<TResult1>(
              onfulfilled ? onfulfilled('ok') : ('ok' as unknown as TResult1),
            )
          },
        })) as unknown as () => Promise<boolean>,
        /**
         * Returns an object whose then getter throws
         */
        badThenGetter: ((): unknown => throwingThen) as () => boolean,
      },
    })
    cleanups.push((): Promise<void> => probe.close())

    const response = await fetch(
      `http://127.0.0.1:${String(probe.port)}/readyz`,
    )
    expect<number>(response.status).toBe(503)
    const body = (await response.json()) as ProbeBody
    expect<ProbeBody>(body).toEqual({
      status: 'unready',
      checks: {
        nothing: false,
        truthyString: false,
        resolvedTruthy: false,
        customThenableTrue: true,
        customThenableString: false,
        badThenGetter: false,
      },
    })
  })

  test('snapshots Prometheus config on start and pre-escapes multi-instance labels', async (): Promise<void> => {
    const metrics = new MetricsHandler()
    const monitorA = new EventLoopMonitor({
      /**
       * Overload threshold in milliseconds
       */
      maxLagMs: 100,
    })
    const monitorB = new EventLoopMonitor({
      /**
       * Overload threshold in milliseconds
       */
      maxLagMs: 100,
    })
    monitorA.recordSample(4)
    monitorB.recordSample(8)

    const mutableLabels: Record<string, string> = {
      /**
       * Environment label
       */
      env: 'prod',
      /**
       * Value containing escapable characters
       */
      note: 'a"b\\c\nd',
    }
    const mutablePrometheus: {
      prefix: string
      labels: Record<string, string>
    } = {
      /**
       * Custom metric prefix
       */
      prefix: 'app',
      /**
       * Mutable static labels
       */
      labels: mutableLabels,
    }

    const probe = await ProbeServer.start({
      /**
       * Ephemeral port
       */
      port: 0,
      /**
       * Pipeline metrics handler
       */
      metrics,
      /**
       * Two monitors producing indexed series
       */
      monitors: [monitorA, monitorB],
      /**
       * Prometheus config mutated after start
       */
      prometheus: mutablePrometheus,
    })
    cleanups.push((): Promise<void> => probe.close())

    mutablePrometheus.prefix = 'invalid prefix!'
    mutableLabels['env'] = 'mutated'
    mutableLabels['bad label'] = 'injected'

    const response = await fetch(
      `http://127.0.0.1:${String(probe.port)}/metrics`,
    )
    expect<number>(response.status).toBe(200)
    const text = await response.text()
    expect<string>(text).toContain(
      'app_connections{env="prod",note="a\\"b\\\\c\\nd"} 0',
    )
    expect<string>(text).toContain(
      'app_event_loop_lag_ms{env="prod",note="a\\"b\\\\c\\nd",monitor="0"} 4',
    )
    expect<string>(text).toContain(
      'app_event_loop_lag_ms{env="prod",note="a\\"b\\\\c\\nd",monitor="1"} 8',
    )
    expect<string>(text).not.toContain('mutated')
    expect<string>(text).not.toContain('injected')
  })

  test('closes connections that exceed the pipelined request cap', async (): Promise<void> => {
    const gate = Promise.withResolvers<boolean>()
    const probe = await ProbeServer.start({
      /**
       * Ephemeral port
       */
      port: 0,
      /**
       * Generous check timeout for pipelined requests
       */
      checkTimeout: 2000,
      /**
       * Slow async readiness check holding the pipeline queue
       */
      checks: {
        /**
         * Waits for test release
         */
        slow: (): Promise<boolean> => gate.promise,
      },
    })
    cleanups.push((): Promise<void> => {
      gate.resolve(true)
      return probe.close()
    })

    const closed = Promise.withResolvers<undefined>()
    const socket = await Bun.connect({
      /**
       * Loopback host
       */
      hostname: '127.0.0.1',
      /**
       * Probe server port
       */
      port: probe.port,
      /**
       * Socket lifecycle hooks
       */
      socket: {
        /**
         * Ignores inbound bytes
         */
        data(): void {
          return
        },
        /**
         * Signals socket closure
         */
        close(): void {
          closed.resolve(undefined)
        },
        /**
         * Resolves on connection end
         */
        end(): void {
          closed.resolve(undefined)
        },
      },
    })
    cleanups.push((): void => {
      socket.end()
    })

    const burst = 'GET /readyz HTTP/1.1\r\nHost: localhost\r\n\r\n'.repeat(20)
    socket.write(burst)

    const timeout = Promise.withResolvers<never>()
    const timer = setTimeout((): void => {
      timeout.reject(new Error('Expected server to close pipelined connection'))
    }, 1000)
    try {
      await Promise.race<undefined>([closed.promise, timeout.promise])
    } finally {
      clearTimeout(timer)
      gate.resolve(true)
    }
  })

  test('enforces connection caps and validates connection limit options', async (): Promise<void> => {
    const badTotal = await caught(
      ProbeServer.start({
        /**
         * Ephemeral port
         */
        port: 0,
        /**
         * Invalid zero cap
         */
        maxConnections: 0,
      }),
    )
    expect<string>(badTotal.message).toBe('Connection limit is invalid')

    const badPerAddress = await caught(
      ProbeServer.start({
        /**
         * Ephemeral port
         */
        port: 0,
        /**
         * Invalid negative per-address cap
         */
        maxConnectionsPerAddress: -1,
      }),
    )
    expect<string>(badPerAddress.message).toBe('Per-address limit is invalid')

    const probe = await ProbeServer.start({
      /**
       * Ephemeral port
       */
      port: 0,
      /**
       * Allow only 1 concurrent connection
       */
      maxConnections: 1,
      /**
       * Allow only 1 connection per peer address
       */
      maxConnectionsPerAddress: 1,
    })
    cleanups.push((): Promise<void> => probe.close())

    const first = await new Bootstrap()
      .handler((channel: Channel): void => {
        channel.pipeline.addLast<SilentHandler>('silent', new SilentHandler())
      })
      .connect({
        /**
         * Loopback interface
         */
        hostname: '127.0.0.1',
        /**
         * Bound probe port
         */
        port: probe.port,
      })
    cleanups.push((): Promise<void> => first.close())

    const rejected = Promise.withResolvers<undefined>()
    const extra = await Bun.connect({
      /**
       * Loopback interface
       */
      hostname: '127.0.0.1',
      /**
       * Bound probe port
       */
      port: probe.port,
      /**
       * Socket lifecycle callbacks
       */
      socket: {
        /**
         * Ignores inbound bytes
         */
        data(): void {
          return
        },
        /**
         * Resolves once rejected socket closes
         */
        close(): void {
          rejected.resolve(undefined)
        },
        /**
         * Resolves once rejected socket ends
         */
        end(): void {
          rejected.resolve(undefined)
        },
      },
    })
    cleanups.push((): void => {
      extra.end()
    })

    const timeout = Promise.withResolvers<never>()
    const timer = setTimeout((): void => {
      timeout.reject(new Error('Expected probe server to reject extra socket'))
    }, 1000)
    try {
      await Promise.race<undefined>([rejected.promise, timeout.promise])
    } finally {
      clearTimeout(timer)
    }
  })
})
