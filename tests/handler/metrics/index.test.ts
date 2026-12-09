import { describe, expect, test } from 'bun:test'

import { MetricsHandler } from '../../../src/handler/index.ts'
import { EchoHandler } from '../../fixtures/handlers/index.ts'
import { Harness } from '../../fixtures/harness/index.ts'

describe('MetricsHandler', (): void => {
  test('counts connections, bytes and messages as handlers come and go', async (): Promise<void> => {
    const metrics = new MetricsHandler({ timing: true })
    const first = new Harness(metrics, new EchoHandler())
    const second = new Harness(metrics, new EchoHandler())

    await first.feed('hello')
    await second.feed('hi')
    await second.channel.close()
    await first.channel.flushed()
    const snapshot = metrics.snapshot()
    const quiet = metrics.snapshot()

    expect<number>(snapshot.connections).toBe(1)
    expect<number>(snapshot.opened).toBe(2)
    expect<number>(snapshot.closed).toBe(1)
    expect<number>(snapshot.bytesRead).toBe(7)
    expect<number>(snapshot.bytesWritten).toBe(7)
    expect<number>(snapshot.messagesRead).toBe(2)
    expect<number>(snapshot.averageTime).toBeGreaterThan(0)
    expect<number>(quiet.bytesRead).toBe(7)
    expect<number>(quiet.readRate).toBe(0)
    expect<number>(quiet.averageTime).toBe(0)

    const moving = new MetricsHandler()
    const late = new Harness()
    const early = new Harness(moving)
    late.channel.pipeline.addFirst<MetricsHandler>('metrics', moving)
    await late.feed('hello')
    await early.feed('hi')
    early.channel.pipeline.remove('handler0')
    const moved = moving.snapshot()

    expect<number>(moved.connections).toBe(1)
    expect<number>(moved.opened).toBe(2)
    expect<number>(moved.bytesRead).toBe(7)
    expect<number>(moved.latencyP50Ms).toBe(0)
    expect<number>(moved.latencyP95Ms).toBe(0)
    expect<number>(moved.latencyP99Ms).toBe(0)
  })

  test('computes latency percentiles and formats Prometheus output', async (): Promise<void> => {
    const metrics = new MetricsHandler({
      /**
       * Enable per-message timing and percentiles
       */
      timing: true,
    })
    const harness = new Harness(metrics, new EchoHandler())

    for (let index = 0; index < 20; index++) {
      await harness.feed('ping')
    }

    const before = metrics.prometheus({
      /**
       * Custom metric prefix
       */
      prefix: 'game',
      /**
       * Static labels with quotes to escape
       */
      labels: {
        /**
         * Service label
         */
        service: 'lobby',
        /**
         * Region label with special characters
         */
        note: 'eu-"west"',
      },
    })
    const snapshot = metrics.snapshot()

    expect<number>(snapshot.latencyP50Ms).toBeGreaterThan(0)
    expect<number>(snapshot.latencyP95Ms).toBeGreaterThanOrEqual(
      snapshot.latencyP50Ms,
    )
    expect<number>(snapshot.latencyP99Ms).toBeGreaterThanOrEqual(
      snapshot.latencyP95Ms,
    )
    expect<string>(before).toContain('# TYPE game_connections gauge\n')
    expect<string>(before).toContain(
      'game_messages_read_total{service="lobby",note="eu-\\"west\\""} 20\n',
    )
    expect<string>(before).toContain('# TYPE game_latency_p99_ms gauge\n')
    expect<string>(before).toContain(
      'game_latency_p50_ms{service="lobby",note="eu-\\"west\\""} ',
    )

    const quiet = metrics.snapshot()
    expect<number>(quiet.latencyP99Ms).toBe(0)
  })
})
