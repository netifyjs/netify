import { describe, expect, test } from 'bun:test'

import { OffloadHandler } from '../../../src/handler/index.ts'
import { WorkerPool } from '../../../src/worker/index.ts'
import { Harness } from '../../fixtures/harness/index.ts'

const square = new URL('../../fixtures/square/index.ts', import.meta.url).href

/**
 * Hands every number to the pool
 * @param pool where the jobs run
 */
const offload = (pool: WorkerPool<number, number>): Harness =>
  new Harness(
    new OffloadHandler<number, number>({
      /**
       * Runs the squaring
       */
      pool,
      /**
       * Numbers only
       * @param message whatever came in
       */
      accepts: (message: unknown): message is number =>
        typeof message === 'number',
    }),
  )

describe('OffloadHandler', (): void => {
  test('passes results on in order and reports a refused job', async (): Promise<void> => {
    const wide = new WorkerPool<number, number>({ script: square, workers: 2 })
    const narrow = new WorkerPool<number, number>({
      /**
       * Squares numbers after a short pause
       */
      script: square,
      /**
       * One thread is plenty
       */
      workers: 1,
      /**
       * Room for one job
       */
      maxQueued: 1,
    })
    const ordered = offload(wide)
    const refused = offload(narrow)
    const unhandled: unknown[] = []
    const keep = (reason: unknown): void => {
      unhandled.push(reason)
    }
    process.on('unhandledRejection', keep)
    await Promise.all([ordered.ready, refused.ready])

    for (let value = 1; value <= 8; value++) {
      await ordered.channel.handleMessage(value)
    }

    void refused.channel.handleMessage(3)
    void refused.channel.handleMessage(4)
    while (ordered.recorder.messages.length < 8) await Bun.sleep(5)
    while (refused.errors().length === 0) await Bun.sleep(5)

    process.off('unhandledRejection', keep)
    await Promise.all([wide.close(), narrow.close()])

    expect<unknown[]>(ordered.recorder.messages).toEqual([
      1, 4, 9, 16, 25, 36, 49, 64,
    ])
    expect<unknown[]>(refused.recorder.messages).toEqual([9])
    expect<string[]>(refused.errors()).toEqual(['Pool is full'])
    expect<unknown[]>(unhandled).toEqual([])
  })
})
