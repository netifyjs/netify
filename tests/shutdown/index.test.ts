import { describe, expect, test } from 'bun:test'

import type { DrainOptions } from '../../src/bootstrap/listener/index.ts'
import { Shutdown, type ShutdownTarget } from '../../src/shutdown/index.ts'

describe('Shutdown', (): void => {
  test('drains and closes targets in order within the shared timeout budget', async (): Promise<void> => {
    const order: string[] = []
    const timeouts: number[] = []
    const first: ShutdownTarget = {
      /**
       * Waits briefly to consume part of the shutdown budget
       * @param options drain timeout passed by Shutdown
       */
      drain: async (options?: DrainOptions): Promise<void> => {
        order.push('first:drain')
        timeouts.push(options?.timeout ?? -1)
        await Bun.sleep(30)
      },
      /**
       * Should not be called on a drainable target
       */
      close: (): Promise<void> => {
        order.push('first:close')
        return Promise.resolve()
      },
    }
    const second: ShutdownTarget = {
      /**
       * Closes directly
       */
      close: (): Promise<void> => {
        order.push('second:close')
        return Promise.resolve()
      },
    }
    const third: ShutdownTarget = {
      /**
       * Receives the remaining timeout budget
       * @param options drain timeout passed by Shutdown
       */
      drain: (options?: DrainOptions): Promise<void> => {
        order.push('third:drain')
        timeouts.push(options?.timeout ?? -1)
        return Promise.resolve()
      },
      /**
       * Unused fallback
       */
      close: (): Promise<void> => Promise.resolve(),
    }

    const shutdown = Shutdown.watch([first, second, third], {
      /**
       * Total budget shared across draining targets
       */
      timeout: 500,
      /**
       * Signal used for watching
       */
      signals: ['SIGUSR2'],
    })

    expect<boolean>(shutdown.isRunning).toBe(false)
    expect<boolean>(shutdown.isDone).toBe(false)

    const running = shutdown.run()

    expect<boolean>(shutdown.isRunning).toBe(true)
    expect<boolean>(shutdown.isDone).toBe(false)

    await running

    expect<boolean>(shutdown.isRunning).toBe(false)
    expect<boolean>(shutdown.isDone).toBe(true)
    expect<string[]>(order).toEqual([
      'first:drain',
      'second:close',
      'third:drain',
    ])
    expect<number>(timeouts[0] ?? -1).toBe(500)
    expect<number>(timeouts[1] ?? -1).toBeLessThan(500)
    expect<number>(timeouts[1] ?? -1).toBeGreaterThanOrEqual(0)
  })

  test('deduplicates concurrent runs and signal triggers', async (): Promise<void> => {
    const gate = Promise.withResolvers<undefined>()
    let calls = 0
    const target: ShutdownTarget = {
      /**
       * Waits on the test gate
       */
      drain: async (): Promise<void> => {
        calls += 1
        await gate.promise
      },
      /**
       * Unused fallback
       */
      close: (): Promise<void> => Promise.resolve(),
    }

    const before = process.listenerCount('SIGUSR2')
    const shutdown = Shutdown.watch([target], {
      /**
       * Duplicate entries are deduplicated
       */
      signals: ['SIGUSR2', 'SIGUSR2'],
    })

    expect<number>(process.listenerCount('SIGUSR2')).toBe(before + 1)

    process.emit('SIGUSR2')
    process.emit('SIGUSR2')
    const first = shutdown.run()
    const second = shutdown.run()

    expect<Promise<void>>(first).toBe(second)
    expect<boolean>(shutdown.isRunning).toBe(true)

    gate.resolve(undefined)
    await first

    expect<number>(calls).toBe(1)
    expect<boolean>(shutdown.isDone).toBe(true)
    expect<Promise<void>>(shutdown.run()).toBe(first)
    expect<number>(process.listenerCount('SIGUSR2')).toBe(before)
  })

  test('isolates target failures via onError and cleans up on stop', async (): Promise<void> => {
    const errors: unknown[] = []
    const closed: string[] = []
    const broken: ShutdownTarget = {
      /**
       * Always rejects
       */
      drain: (): Promise<void> => Promise.reject(new Error('drain broke')),
      /**
       * Unused fallback
       */
      close: (): Promise<void> => Promise.resolve(),
    }
    const failingClose: ShutdownTarget = {
      /**
       * Always rejects
       */
      close: (): Promise<void> => Promise.reject(new Error('close broke')),
    }
    const healthy: ShutdownTarget = {
      /**
       * Records closure after earlier failures
       */
      close: (): Promise<void> => {
        closed.push('healthy')
        return Promise.resolve()
      },
    }

    const shutdown = Shutdown.watch([broken, failingClose, healthy], {
      /**
       * Captures per-target errors
       * @param error failure thrown by a target
       */
      onError: (error: unknown): void => {
        errors.push(error)
      },
      /**
       * Signal used for watching
       */
      signals: ['SIGUSR2'],
    })

    await shutdown.run()

    expect<string[]>(closed).toEqual(['healthy'])
    expect<string[]>(
      errors.map((error: unknown): string =>
        error instanceof Error ? error.message : String(error),
      ),
    ).toEqual(['drain broke', 'close broke'])

    const before = process.listenerCount('SIGUSR2')
    const stopped = Shutdown.watch([healthy], {
      /**
       * Signal detached before firing
       */
      signals: ['SIGUSR2'],
    })

    expect<number>(process.listenerCount('SIGUSR2')).toBe(before + 1)

    stopped.stop()
    stopped.stop()

    expect<number>(process.listenerCount('SIGUSR2')).toBe(before)
  })

  test('rejects invalid timeout and empty signal list', (): void => {
    const target: ShutdownTarget = {
      /**
       * No-op close
       */
      close: (): Promise<void> => Promise.resolve(),
    }

    expect<() => Shutdown>((): Shutdown =>
      Shutdown.watch([target], {
        /**
         * Negative timeout
         */
        timeout: -1,
      }),
    ).toThrow(RangeError)

    expect<() => Shutdown>((): Shutdown =>
      Shutdown.watch([target], {
        /**
         * Non-finite timeout
         */
        timeout: Number.NaN,
      }),
    ).toThrow(RangeError)

    expect<() => Shutdown>((): Shutdown =>
      Shutdown.watch([target], {
        /**
         * Infinite timeout
         */
        timeout: Number.POSITIVE_INFINITY,
      }),
    ).toThrow(RangeError)

    expect<() => Shutdown>((): Shutdown =>
      Shutdown.watch([target], {
        /**
         * No signals to watch
         */
        signals: [],
      }),
    ).toThrow(RangeError)
  })

  test('bounds hung close targets to the timeout budget and isolates throwing onError', async (): Promise<void> => {
    const errors: string[] = []
    const closed: string[] = []
    const hung: ShutdownTarget = {
      /**
       * Never settles
       */
      close: (): Promise<void> => new Promise<void>((): void => undefined),
    }
    const next: ShutdownTarget = {
      /**
       * Still closes after a hung target times out and onError throws
       */
      close: (): Promise<void> => {
        closed.push('next')
        return Promise.resolve()
      },
    }

    const shutdown = Shutdown.watch([hung, next], {
      /**
       * Short timeout for hung close target
       */
      timeout: 30,
      /**
       * Captures errors then throws to verify loop isolation
       * @param error target error
       */
      onError: (error: unknown): void => {
        errors.push(error instanceof Error ? error.message : String(error))
        throw new Error('logger failed')
      },
      /**
       * Signal used for watching
       */
      signals: ['SIGUSR2'],
    })

    await shutdown.run()

    expect<string[]>(errors).toEqual(['Shutdown timed out'])
    expect<string[]>(closed).toEqual(['next'])
    expect<boolean>(shutdown.isDone).toBe(true)
  })
})
