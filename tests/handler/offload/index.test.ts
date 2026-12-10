import { describe, expect, test } from 'bun:test'

import { ByteBuf, ByteBufPool } from '../../../src/buffer/index.ts'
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

    for (let value = 1; value <= 8; value++) {
      ordered.channel.receive(value, 1)
    }

    held.channel.receive(3, 1)
    held.channel.receive(4, 1)
    expect<boolean>(held.channel.isReadPaused).toBe(true)
    while (ordered.recorder.messages.length < 8) await Bun.sleep(5)
    while (held.recorder.messages.length < 2) await Bun.sleep(5)

    process.off('unhandledRejection', keep)
    await Promise.all([wide.close(), narrow.close()])

    expect<unknown[]>(ordered.recorder.messages).toEqual([
      1, 4, 9, 16, 25, 36, 49, 64,
    ])
    expect<unknown[]>(held.recorder.messages).toEqual([9, 16])
    expect<boolean>(held.channel.isReadPaused).toBe(false)
    expect<string[]>(held.errors()).toEqual([])
    expect<unknown[]>(unhandled).toEqual([])
  })

  test('retains pooled ByteBuf messages across queued work and releases on removal', async (): Promise<void> => {
    const previousDebug = ByteBuf.debugFrames
    ByteBuf.debugFrames = true
    try {
      const pool = new WorkerPool<number, number>({
        /**
         * Squares numbers after a short pause
         */
        script: square,
        /**
         * Single worker
         */
        workers: 1,
        /**
         * Enough room so reads stay open while jobs run
         */
        maxQueued: 4,
      })
      const bufferPool = new ByteBufPool(4)
      const harness = new Harness(
        new OffloadHandler<number, number>({
          /**
           * Worker pool for numbers
           */
          pool,
          /**
           * Only offload numbers
           * @param message incoming item
           */
          accepts: (message: unknown): message is number =>
            typeof message === 'number',
        }),
      )

      const backing = ByteBuf.fromString('hello')
      const frame = backing.sliceInto(0, 5, ByteBuf.forPool(bufferPool))
      harness.channel.receive(3, 1)
      harness.channel.receive(frame, 5)
      frame.release()

      while (harness.recorder.messages.length < 2) await Bun.sleep(5)

      expect<unknown>(harness.recorder.messages[0]).toBe(9)
      const delivered = harness.recorder.messages[1]
      expect<boolean>(delivered instanceof ByteBuf).toBe(true)
      expect<string>(
        delivered instanceof ByteBuf ? delivered.toString() : '',
      ).toBe('hello')
      expect<string[]>(harness.errors()).toEqual([])

      let isFull = true
      const waiter = Promise.withResolvers<undefined>()
      const seenBytes: string[] = []
      const fakePool = {
        get isFull(): boolean {
          return isFull
        },
        room: (): Promise<void> => waiter.promise,
        run: (input: ByteBuf): Promise<number> => {
          seenBytes.push(input.toString())
          return Promise.resolve(input.readableBytes)
        },
      } as unknown as WorkerPool<ByteBuf, number>
      const deferredHarness = new Harness(
        new OffloadHandler<ByteBuf, number>({
          /**
           * Pool that starts full so runLater awaits room
           */
          pool: fakePool,
          /**
           * Offload ByteBuf messages
           * @param message incoming item
           */
          accepts: (message: unknown): message is ByteBuf =>
            message instanceof ByteBuf,
        }),
      )
      const jobBacking = ByteBuf.fromString('later')
      const jobFrame = jobBacking.sliceInto(0, 5, ByteBuf.forPool(bufferPool))
      deferredHarness.channel.receive(jobFrame, 5)
      jobFrame.release()
      isFull = false
      waiter.resolve(undefined)
      while (deferredHarness.recorder.messages.length < 1) await Bun.sleep(5)

      expect<string[]>(seenBytes).toEqual(['later'])
      expect<unknown[]>(deferredHarness.recorder.messages).toEqual([5])
      expect<number>(jobFrame.refCnt).toBe(0)

      const removalHarness = new Harness(
        new OffloadHandler<number, number>({
          /**
           * Worker pool for numbers
           */
          pool,
          /**
           * Only offload numbers
           * @param message incoming item
           */
          accepts: (message: unknown): message is number =>
            typeof message === 'number',
        }),
      )
      const queuedBacking = ByteBuf.fromString('drop')
      const queuedFrame = queuedBacking.sliceInto(
        0,
        4,
        ByteBuf.forPool(bufferPool),
      )
      removalHarness.channel.receive(4, 1)
      removalHarness.channel.receive(queuedFrame, 4)
      queuedFrame.release()
      removalHarness.channel.pipeline.remove('handler0')

      expect<number>(queuedFrame.refCnt).toBe(0)
      await pool.close()
    } finally {
      ByteBuf.debugFrames = previousDebug
    }
  })
})
