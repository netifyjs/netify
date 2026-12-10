import { describe, expect, test } from 'bun:test'

import {
  ReadTimeoutError,
  ReadTimeoutHandler,
  WriteTimeoutError,
  WriteTimeoutHandler,
} from '../../../src/handler/index.ts'
import { EchoHandler } from '../../fixtures/handlers/index.ts'
import { Harness } from '../../fixtures/harness/index.ts'

describe('timeout handlers', (): void => {
  test('close when reads stop or a write stalls', async (): Promise<void> => {
    const reads = new Harness(new ReadTimeoutHandler(20))
    const writes = new Harness(new WriteTimeoutHandler(20))
    const flowing = new Harness(new WriteTimeoutHandler(20))
    writes.transport.budget = 0

    writes.channel.writeAndFlush(Uint8Array.of(1, 2, 3))
    flowing.channel.writeAndFlush(Uint8Array.of(1, 2, 3))
    await Promise.all([reads.channel.closed, writes.channel.closed])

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
    expect<string[]>(flowing.errors()).toEqual([])
    expect<boolean>(flowing.channel.isActive).toBe(true)
    expect<boolean>(writes.transport.ended).toBe(true)

    for (const timeout of [Number.NaN, 0, 2 ** 31]) {
      expect<() => ReadTimeoutHandler>(
        (): ReadTimeoutHandler => new ReadTimeoutHandler(timeout),
      ).toThrow('Timeout is invalid')
      expect<() => WriteTimeoutHandler>(
        (): WriteTimeoutHandler => new WriteTimeoutHandler(timeout),
      ).toThrow('Timeout is invalid')
    }

    const echoed = new Harness(new WriteTimeoutHandler(25), new EchoHandler())
    const stalled = new Harness(new WriteTimeoutHandler(25), new EchoHandler())
    stalled.transport.budget = 0

    await echoed.feed(Uint8Array.of(1, 2, 3))
    await stalled.feed(Uint8Array.of(4, 5, 6))
    await stalled.channel.closed

    expect<number[]>(echoed.transport.written()).toEqual([1, 2, 3])
    expect<string[]>(echoed.errors()).toEqual([])
    expect<boolean>(echoed.channel.isActive).toBe(true)
    expect<string[]>(stalled.errors()).toEqual(['Write timed out'])
  })
})
