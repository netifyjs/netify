import { describe, expect, test } from 'bun:test'

import { EventQueue } from '../../../src/channel/index.ts'
import { caught } from '../../fixtures/rejection/index.ts'

describe('EventQueue', (): void => {
  test('runs tasks in order past a failure', async (): Promise<void> => {
    const events: string[] = []
    const queue = new EventQueue({
      /**
       * Notes the backlog starting
       */
      onBusy: (): void => {
        events.push('busy')
      },
      /**
       * Notes the backlog clearing
       */
      onIdle: (): void => {
        events.push('idle')
      },
    })

    const tasks = Promise.all([
      queue.run(async (): Promise<void> => {
        await Bun.sleep(5)
        events.push('1')
      }),
      caught(
        queue.run((): void => {
          throw new Error('Task failed')
        }),
      ),
      queue.run((): void => {
        events.push('3')
      }),
    ])
    const size = queue.size
    const [, failure] = await tasks
    await Bun.sleep(0)

    expect<number>(size).toBe(3)
    expect<string>(failure.message).toBe('Task failed')
    expect<string[]>(events).toEqual(['busy', '1', '3', 'idle'])
  })
})
