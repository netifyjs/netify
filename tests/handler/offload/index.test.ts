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
  test('passes results on in order and holds reads for a full pool', async (): Promise<void> => {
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
    const held = offload(narrow)
    const unhandled: unknown[] = []
    const keep = (reason: unknown): void => {
      unhandled.push(reason)
    }
    process.on('unhandledRejection', keep)
    await Promise.all([ordered.ready, held.ready])

    for (let value = 1; value <= 8; value++) {
      await ordered.channel.handleMessage(value)
    }

    void held.channel.handleMessage(3)
    void held.channel.handleMessage(4)
    while (ordered.recorder.messages.length < 8) await Bun.sleep(5)
    while (held.recorder.messages.length < 2) await Bun.sleep(5)

    process.off('unhandledRejection', keep)
    await Promise.all([wide.close(), narrow.close()])

    expect<unknown[]>(ordered.recorder.messages).toEqual([
      1, 4, 9, 16, 25, 36, 49, 64,
    ])
    expect<unknown[]>(held.recorder.messages).toEqual([9, 16])
    expect<string[]>(held.errors()).toEqual([])
    expect<unknown[]>(unhandled).toEqual([])
  })
})
