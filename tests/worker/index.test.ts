import { afterEach, describe, expect, test } from 'bun:test'
import { readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import {
  WorkerGroup,
  WorkerPool,
  type WorkerPoolStats,
} from '../../src/worker/index.ts'
import { MemoryLogger } from '../fixtures/logger/index.ts'
import { caught } from '../fixtures/rejection/index.ts'
import { TestPorts } from '../fixtures/ports/index.ts'

const square = new URL('../fixtures/square/index.ts', import.meta.url).href
const thread = new URL('../fixtures/thread/index.ts', import.meta.url).href
const flaky = new URL('../fixtures/flaky/index.ts', import.meta.url).href
const stall = new URL('../fixtures/stall/index.ts', import.meta.url).href
const sleep = new URL('../fixtures/sleep/index.ts', import.meta.url).href
const pools: WorkerPool<number, number>[] = []
const groups: WorkerGroup[] = []

/**
 * Starts a two thread squaring pool that gets closed after the test
 */
const createPool = (): WorkerPool<number, number> => {
  const pool = new WorkerPool<number, number>({ script: square, workers: 2 })

  pools.push(pool)
  return pool
}

/**
 * Connects and reads the greeting line
 * @param port where the threads listen
 */
const greet = async (port: number): Promise<string> => {
  const line = Promise.withResolvers<string>()

  await Bun.connect({
    hostname: '127.0.0.1',
    port,
    socket: {
      /**
       * Resolves with whatever the thread said
       */
      data: (socket, bytes: Uint8Array): void => {
        line.resolve(new TextDecoder().decode(bytes).trim())
        socket.end()
      },
      /**
       * Hung up without a greeting
       */
      close: (): void => {
        line.resolve('')
      },
    },
  }).catch((): void => {
    line.resolve('')
  })
  return line.promise
}

afterEach(async (): Promise<void> => {
  await Promise.all(
    pools
      .splice(0)
      .map((pool: WorkerPool<number, number>): Promise<void> => pool.close()),
  )
  await Promise.all(
    groups.splice(0).map((group: WorkerGroup): Promise<void> => group.stop()),
  )
})

describe('WorkerPool', (): void => {
  test('runs jobs on worker threads, holds the extras back and replaces a thread that dies', async (): Promise<void> => {
    const pool = createPool()

    const results = await Promise.all(
      [1, 2, 3, 4, 5, 6].map((value: number): Promise<number> =>
        pool.run(value),
      ),
    )
    const error = await caught(pool.run(-1))

    expect<number[]>(results).toEqual([1, 4, 9, 16, 25, 36])
    expect<string>(error.message).toBe('Input is negative')

    const single = new WorkerPool<number, number>({
      script: square,
      workers: 1,
    })
    pools.push(single)

    const died = await caught(single.run(0))
    const invalid = await caught(single.run(Symbol('ana') as never))
    const burst = [3, 4, 5, 6, 7].map((value: number): Promise<number> =>
      single.run(value),
    )
    const waiting = single.stats.queued
    const squares = await Promise.all(burst)

    expect<string>(died.message).toBe('Worker failed')
    expect<string>(invalid.message).toBe('Input is invalid')
    expect<number>(waiting).toBe(3)
    expect<number[]>(squares).toEqual([9, 16, 25, 36, 49])
    expect<number>(single.size).toBe(0)
    expect<WorkerPoolStats>(single.stats).toEqual({
      running: 0,
      threads: 1,
      queued: 0,
      completed: 5,
      failed: 1,
      restarts: 1,
    })
  })

  test('replaces a thread stuck on a job and keeps a long backlog moving', async (): Promise<void> => {
    const pool = new WorkerPool<number, number>({
      script: stall,
      workers: 1,
      jobTimeout: 1000,
      maxQueued: 10_000,
    })
    pools.push(pool)

    const stuck = await caught(pool.run(-1))
    const doubled = await Promise.all(
      Array.from({ length: 5000 }, (_: unknown, index: number) =>
        pool.run(index),
      ),
    )

    expect<string>(stuck.message).toBe('Job timed out')
    expect<number | undefined>(doubled[4999]).toBe(9998)
    expect<WorkerPoolStats>(pool.stats).toEqual({
      running: 0,
      threads: 1,
      queued: 0,
      completed: 5000,
      failed: 1,
      restarts: 1,
    })
  })

  test('times out per job instead of queued wait, queues during restart backoff and wakes room after feed errors', async (): Promise<void> => {
    const timed = new WorkerPool<number, number>({
      /**
       * Sleeps per job
       */
      script: sleep,
      /**
       * Single worker forces queueing
       */
      workers: 1,
      /**
       * Longer than one job, shorter than three combined
       */
      jobTimeout: 500,
    })
    pools.push(timed)

    const slept = await Promise.all([
      timed.run(200),
      timed.run(200),
      timed.run(200),
    ])
    expect<number[]>(slept).toEqual([200, 200, 200])

    const recovering = new WorkerPool<number, number>({
      /**
       * Zero input terminates the worker
       */
      script: square,
      /**
       * Single worker enters backoff after two quick crashes
       */
      workers: 1,
    })
    pools.push(recovering)

    await caught(recovering.run(0))
    await caught(recovering.run(0))
    const queuedDuringBackoff = recovering.run(5)
    expect<number>(await queuedDuringBackoff).toBe(25)

    const narrow = new WorkerPool<number, number>({
      /**
       * Sleeps per job
       */
      script: sleep,
      /**
       * Single worker with room for three jobs total
       */
      workers: 1,
      /**
       * Cap that fills after three jobs
       */
      maxQueued: 3,
    })
    pools.push(narrow)

    const first = narrow.run(25)
    const second = narrow.run(25)
    const bad = narrow.run(Symbol('bad') as never)
    expect<boolean>(narrow.isFull).toBe(true)

    const room = narrow.room()
    const [firstResult, secondResult, badError] = await Promise.all([
      first,
      second,
      caught(bad),
      room,
    ])
    expect<number[]>([firstResult, secondResult]).toEqual([25, 25])
    expect<string>(badError.message).toBe('Input is invalid')
    expect<number>(narrow.stats.failed).toBe(1)
  })
})

describe('WorkerGroup', (): void => {
  test('shares a port and memory, links its threads and brings a dead thread back', async (): Promise<void> => {
    const port = await new TestPorts().take()
    const shared = new SharedArrayBuffer(4)
    const journal = join(tmpdir(), `netify-journal-${crypto.randomUUID()}`)
    const logger = new MemoryLogger()
    writeFileSync(journal, '')
    const flakes = new WorkerGroup({
      script: flaky,
      workers: 1,
      env: { JOURNAL: journal },
      logger,
    }).start()
    groups.push(flakes)
    groups.push(
      new WorkerGroup({
        script: thread,
        workers: 2,
        shared,
        env: { PORT: String(port) },
      }).start(),
    )

    const seen = new Set<string>()
    let connections = 0
    const deadline = Date.now() + 10000

    while (seen.size < 2 && Date.now() < deadline) {
      const line = await greet(port)
      if (line === '') await Bun.sleep(20)
      else {
        seen.add(line)
        connections += 1
      }
    }

    for (let attempt = 0; attempt < 200; attempt++) {
      if (readFileSync(journal, 'utf8') === 'start\nstart\n') break
      await Bun.sleep(20)
    }

    await Bun.sleep(100)
    const restarts = flakes.stats.restarts
    await flakes.stop()
    const lines = readFileSync(journal, 'utf8')
    rmSync(journal, { force: true })

    expect<string[]>([...seen].sort()).toEqual([
      'thread 0 near 1',
      'thread 1 near 0',
    ])
    expect<number>(Atomics.load(new Int32Array(shared), 0)).toBe(connections)
    expect<string>(lines).toBe('start\nstart\nstop\n')
    expect<string | undefined>(logger.entries[0]?.message).toBe('Worker failed')
    expect<number>(restarts).toBe(1)
  }, 15000)
})
