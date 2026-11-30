import { describe, expect, test } from 'bun:test'

import {
  ReadTimeoutError,
  ReadTimeoutHandler,
  WriteTimeoutError,
  WriteTimeoutHandler,
} from '../../../src/handler/index.ts'
import { Harness } from '../../fixtures/harness/index.ts'

describe('timeout handlers', (): void => {
  test('close when reads stop or a write stalls', async (): Promise<void> => {
    const reads = new Harness(new ReadTimeoutHandler(20))
    const writes = new Harness(new WriteTimeoutHandler(20))
    const syncs = new Harness(new WriteTimeoutHandler(20))
    writes.transport.budget = 0
    syncs.transport.budget = 0
    await syncs.ready

    void writes.channel.writeAndFlush(Uint8Array.of(1, 2, 3))
    syncs.channel.writeAndFlushSync(Uint8Array.of(1, 2, 3))
    await Promise.all([
      reads.channel.closed,
      writes.channel.closed,
      syncs.channel.closed,
    ])

    expect<string[]>([...reads.errors(), ...writes.errors()]).toEqual([
      'Read timed out',
      'Write timed out',
    ])
    expect<boolean>(reads.recorder.errors[0] instanceof ReadTimeoutError).toBe(
      true,
    )
    expect<boolean>(
      writes.recorder.errors[0] instanceof WriteTimeoutError,
    ).toBe(true)
    expect<string[]>(syncs.errors()).toEqual(['Write timed out'])

    for (const timeout of [Number.NaN, 0, 2 ** 31]) {
      expect<() => ReadTimeoutHandler>(
        (): ReadTimeoutHandler => new ReadTimeoutHandler(timeout),
      ).toThrow('Timeout is invalid')
      expect<() => WriteTimeoutHandler>(
        (): WriteTimeoutHandler => new WriteTimeoutHandler(timeout),
      ).toThrow('Timeout is invalid')
    }
  })
})
