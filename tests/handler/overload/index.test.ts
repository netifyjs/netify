import { afterEach, describe, expect, test } from 'bun:test'

import {
  Bootstrap,
  ServerBootstrap,
  type ServerChannel,
} from '../../../src/tcp/index.ts'
import type { Channel, HandlerContext } from '../../../src/channel/index.ts'
import {
  EventLoopMonitor,
  OverloadHandler,
  type OverloadSnapshot,
} from '../../../src/handler/overload/index.ts'
import { Collector } from '../../fixtures/collector/index.ts'
import {
  EchoHandler,
  TextDecoderHandler,
} from '../../fixtures/handlers/index.ts'
import { Harness } from '../../fixtures/harness/index.ts'
import { MemoryLogger } from '../../fixtures/logger/index.ts'

const hostname = '127.0.0.1'
const servers: ServerChannel[] = []
const clients: Channel[] = []
const monitors: EventLoopMonitor[] = []

afterEach(async (): Promise<void> => {
  for (const monitor of monitors.splice(0)) {
    monitor.stop()
  }

  await Promise.allSettled<unknown>(
    clients.splice(0).map((channel: Channel): Promise<void> => channel.close()),
  )
  await Promise.allSettled<unknown>(
    servers
      .splice(0)
      .map((server: ServerChannel): Promise<void> => server.close()),
  )
})

describe('Overload', (): void => {
  test('trips and recovers with lag EWMA, hysteresis, peak reset and heap pressure', (): void => {
    const transitions: { overloaded: boolean; trips: number }[] = []
    let shouldThrow = true
    const monitor = new EventLoopMonitor({
      /**
       * Threshold that trips overload
       */
      maxLagMs: 100,
      /**
       * Ceiling required to recover
       */
      recoverLagMs: 50,
      /**
       * Heap pressure trip threshold
       */
      maxHeapBytes: 1000,
      /**
       * Heap recovery ceiling
       */
      recoverHeapBytes: 800,
      /**
       * Consecutive healthy samples needed
       */
      recoverSamples: 2,
      /**
       * Equal blend for predictable math
       */
      smoothing: 0.5,
      /**
       * Captures state transitions and tests error isolation
       * @param overloaded new state
       * @param snapshot latest counters
       */
      onChange: (overloaded: boolean, snapshot: OverloadSnapshot): void => {
        transitions.push({ overloaded, trips: snapshot.trips })
        if (shouldThrow) {
          shouldThrow = false
          throw new Error('Callback failed')
        }
      },
    })

    monitor.recordSample(40, 500)
    expect<boolean>(monitor.isOverloaded).toBe(false)
    expect<number>(monitor.lagMs).toBe(40)

    monitor.recordSample(180, 500)
    expect<number>(monitor.lagMs).toBe(110)
    expect<boolean>(monitor.isOverloaded).toBe(true)
    expect<boolean>(monitor.admit('127.0.0.1')).toBe(false)

    monitor.recordSample(30, 500)
    expect<number>(monitor.lagMs).toBe(70)
    expect<boolean>(monitor.isOverloaded).toBe(true)

    monitor.recordSample(10, 500)
    expect<number>(monitor.lagMs).toBe(40)
    expect<boolean>(monitor.isOverloaded).toBe(true)

    monitor.recordSample(100, 500)
    expect<number>(monitor.lagMs).toBe(70)
    expect<boolean>(monitor.isOverloaded).toBe(true)

    monitor.recordSample(10, 500)
    expect<boolean>(monitor.isOverloaded).toBe(true)

    monitor.recordSample(10, 500)
    expect<boolean>(monitor.isOverloaded).toBe(false)
    expect<boolean>(monitor.admit('127.0.0.1')).toBe(true)

    const peakBeforeReset = monitor.snapshot()
    expect<number>(peakBeforeReset.maxLagMs).toBe(180)
    expect<number>(peakBeforeReset.samples).toBe(7)
    expect<number>(peakBeforeReset.trips).toBe(1)
    expect<number>(peakBeforeReset.heapBytes).toBe(500)

    monitor.resetPeak()
    expect<number>(monitor.snapshot().maxLagMs).toBe(0)

    monitor.recordSample(10, 1200)
    expect<boolean>(monitor.isOverloaded).toBe(true)

    monitor.recordSample(10, 850)
    monitor.recordSample(10, 850)
    expect<boolean>(monitor.isOverloaded).toBe(true)

    monitor.recordSample(10, 700)
    expect<boolean>(monitor.isOverloaded).toBe(true)

    monitor.recordSample(10, 700)
    expect<boolean>(monitor.isOverloaded).toBe(false)
    expect<{ overloaded: boolean; trips: number }[]>(transitions).toEqual([
      { overloaded: true, trips: 1 },
      { overloaded: false, trips: 1 },
      { overloaded: true, trips: 2 },
      { overloaded: false, trips: 2 },
    ])
  })

  test('validates options and samples live event loop drift', async (): Promise<void> => {
    expect<() => EventLoopMonitor>(
      (): EventLoopMonitor =>
        new EventLoopMonitor({
          /**
           * Below minimum interval
           */
          interval: 4,
        }),
    ).toThrow(RangeError)
    expect<() => EventLoopMonitor>(
      (): EventLoopMonitor =>
        new EventLoopMonitor({
          /**
           * Non-positive max lag
           */
          maxLagMs: 0,
        }),
    ).toThrow(RangeError)
    expect<() => EventLoopMonitor>(
      (): EventLoopMonitor =>
        new EventLoopMonitor({
          /**
           * Trip threshold
           */
          maxLagMs: 50,
          /**
           * Above max lag
           */
          recoverLagMs: 60,
        }),
    ).toThrow(RangeError)
    expect<() => EventLoopMonitor>(
      (): EventLoopMonitor =>
        new EventLoopMonitor({
          /**
           * Negative heap threshold
           */
          maxHeapBytes: -1,
        }),
    ).toThrow(RangeError)
    expect<() => EventLoopMonitor>(
      (): EventLoopMonitor =>
        new EventLoopMonitor({
          /**
           * Heap threshold
           */
          maxHeapBytes: 100,
          /**
           * Above heap threshold
           */
          recoverHeapBytes: 200,
        }),
    ).toThrow(RangeError)
    expect<() => EventLoopMonitor>(
      (): EventLoopMonitor =>
        new EventLoopMonitor({
          /**
           * Less than one sample
           */
          recoverSamples: 0,
        }),
    ).toThrow(RangeError)
    expect<() => EventLoopMonitor>(
      (): EventLoopMonitor =>
        new EventLoopMonitor({
          /**
           * Out of range smoothing
           */
          smoothing: 1.5,
        }),
    ).toThrow(RangeError)

    const live = EventLoopMonitor.start({
      /**
       * Fast sampling interval for the test
       */
      interval: 10,
    })
    monitors.push(live)

    expect<boolean>(live.isRunning).toBe(true)
    expect<() => void>((): void => {
      live.recordSample(-1)
    }).toThrow(RangeError)

    await Bun.sleep(45)
    live.stop()
    live.stop()

    expect<boolean>(live.isRunning).toBe(false)
    expect<number>(live.snapshot().samples).toBeGreaterThanOrEqual(1)
    expect<number>(live.snapshot().heapBytes).toBeGreaterThan(0)
  })

  test('gates new connections on ServerBootstrap via admit', async (): Promise<void> => {
    const monitor = new EventLoopMonitor({
      /**
       * Threshold for overload
       */
      maxLagMs: 100,
      /**
       * Threshold for recovery
       */
      recoverLagMs: 50,
      /**
       * Immediate recovery after one healthy sample
       */
      recoverSamples: 1,
      /**
       * No smoothing for direct samples
       */
      smoothing: 1,
    })
    let allocations = 0
    const server = await new ServerBootstrap()
      .options({
        /**
         * Sheds new sockets during overload
         */
        admit: monitor.admit,
      })
      .childHandler((channel: Channel): void => {
        allocations += 1
        channel.pipeline.addLast<EchoHandler>('echo', new EchoHandler())
      })
      .bind({
        /**
         * Local loopback interface
         */
        hostname,
        /**
         * Ephemeral test port
         */
        port: 0,
      })
    servers.push(server)

    const dialEcho = async (payload: string): Promise<string> => {
      const collector = new Collector()
      const channel = await new Bootstrap()
        .options({
          /**
           * Suppresses test console logs
           */
          logger: new MemoryLogger(),
        })
        .handler((child: Channel): void => {
          child.pipeline.addLast<Collector>('collector', collector)
        })
        .connect({
          /**
           * Server host
           */
          hostname,
          /**
           * Bound server port
           */
          port: server.port,
        })
      clients.push(channel)
      channel.writeAndFlush(new TextEncoder().encode(payload))
      return collector.text(payload.length)
    }

    expect<string>(await dialEcho('one')).toBe('one')
    expect<number>(allocations).toBe(1)

    monitor.recordSample(150)
    await new Bootstrap()
      .options({
        /**
         * Suppresses test console logs
         */
        logger: new MemoryLogger(),
      })
      .handler((): void => {
        return
      })
      .connect({
        /**
         * Server host
         */
        hostname,
        /**
         * Bound server port
         */
        port: server.port,
      })
      .then(
        (channel: Channel): Promise<void> => {
          clients.push(channel)
          return channel.closed
        },
        (): void => undefined,
      )
    expect<number>(allocations).toBe(1)

    monitor.recordSample(10)
    expect<string>(await dialEcho('two')).toBe('two')
    expect<number>(allocations).toBe(2)
  })

  test('OverloadHandler sheds, exempts, reports and closes across shared channels', async (): Promise<void> => {
    const monitor = new EventLoopMonitor({
      /**
       * Trip threshold
       */
      maxLagMs: 100,
      /**
       * Recovery threshold
       */
      recoverLagMs: 50,
      /**
       * Single healthy sample to recover
       */
      recoverSamples: 1,
      /**
       * Direct samples
       */
      smoothing: 1,
    })
    const shedEvents: { channelId: number; message: unknown }[] = []
    const dropper = new OverloadHandler({
      /**
       * Shared lag monitor
       */
      monitor,
      /**
       * Drops shed traffic
       */
      action: 'drop',
      /**
       * Lets heartbeat messages pass
       * @param _context pipeline position
       * @param message decoded payload
       */
      exempt: (_context: HandlerContext, message: unknown): boolean =>
        message === 'ping',
      /**
       * Records each shed message
       * @param context pipeline position
       * @param message dropped payload
       */
      onShed: (context: HandlerContext, message: unknown): void => {
        shedEvents.push({ channelId: context.channel.id, message })
      },
    })

    const first = new Harness(new TextDecoderHandler(), dropper)
    const second = new Harness(new TextDecoderHandler(), dropper)

    await first.feed('hello')
    await second.feed('world')
    expect<string[]>(first.texts()).toEqual(['hello'])
    expect<string[]>(second.texts()).toEqual(['world'])
    expect<number>(dropper.shed).toBe(0)

    monitor.recordSample(120)
    await first.feed('drop-a', 'ping')
    await second.feed('drop-b')

    expect<string[]>(first.texts()).toEqual(['hello', 'ping'])
    expect<string[]>(second.texts()).toEqual(['world'])
    expect<number>(dropper.shed).toBe(2)
    expect<{ channelId: number; message: unknown }[]>(shedEvents).toEqual([
      { channelId: first.channel.id, message: 'drop-a' },
      { channelId: second.channel.id, message: 'drop-b' },
    ])

    monitor.recordSample(10)
    await first.feed('after')
    expect<string[]>(first.texts()).toEqual(['hello', 'ping', 'after'])

    const closer = new OverloadHandler({
      /**
       * Shared lag monitor
       */
      monitor,
      /**
       * Closes the channel on shed
       */
      action: 'close',
    })
    const victim = new Harness(new TextDecoderHandler(), closer)

    monitor.recordSample(150)
    await victim.feed('bye')
    await victim.channel.closed

    expect<number>(closer.shed).toBe(1)
    expect<boolean>(victim.channel.isActive).toBe(false)
    expect<string[]>(victim.texts()).toEqual([])
  })

  test('keeps a single timer loop after re-entrant stop and start in onChange', async (): Promise<void> => {
    let restarted = false
    const triggered = Promise.withResolvers<undefined>()
    const monitor = new EventLoopMonitor({
      /**
       * Short interval so the test runs quickly
       */
      interval: 10,
      /**
       * Low heap cap so the first live tick trips overload
       */
      maxHeapBytes: 1,
      /**
       * Restarts the monitor inside the overload transition
       */
      onChange: (): void => {
        if (restarted) return

        restarted = true
        monitor.stop()
        monitor.start()
        triggered.resolve(undefined)
      },
    })
    monitors.push(monitor)
    monitor.start()

    await triggered.promise
    await Bun.sleep(25)
    monitor.stop()

    const stoppedSamples = monitor.snapshot().samples
    await Bun.sleep(40)

    expect<boolean>(monitor.isRunning).toBe(false)
    expect<number>(monitor.snapshot().samples).toBe(stoppedSamples)
  })
})
