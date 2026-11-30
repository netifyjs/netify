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
    await Promise.all([late.ready, early.ready])

    late.channel.pipeline.addFirst<MetricsHandler>('metrics', moving)
    await late.feed('hello')
    await early.feed('hi')
    early.channel.pipeline.remove<MetricsHandler>('handler0')
    const moved = moving.snapshot()

    expect<number>(moved.connections).toBe(1)
    expect<number>(moved.opened).toBe(2)
    expect<number>(moved.bytesRead).toBe(7)
  })
})
