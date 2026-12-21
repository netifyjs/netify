import { afterEach, describe, expect, test } from 'bun:test'

import {
  NoHandlerError,
  ShardDownError,
  ShardStoppedError,
} from '../../../../src/index.ts'
import { caught } from '../../../fixtures/rejection/index.ts'
import { LocalShards } from '../../../fixtures/shards/index.ts'

let shards: LocalShards | null = null

afterEach(async (): Promise<void> => {
  await shards?.close()
  shards = null
})

describe('link errors', (): void => {
  test('reject with a type for a missing handler and a shard that is down', async (): Promise<void> => {
    shards = new LocalShards(3)
    const first = await shards.open(0)
    const second = await shards.open(1)
    second.handle('nested', (): Promise<unknown> =>
      second.request<unknown>(2, 'any', null),
    )

    const absent = await caught(first.request<number>(1, 'missing', 1))
    const own = await caught(first.request<number>(0, 'missing', 1))
    const stopped = await caught(first.request<number>(2, 'missing', 1))
    const nested = await caught(first.request<unknown>(1, 'nested', null))

    expect<boolean>(absent instanceof NoHandlerError).toBe(true)
    expect<string>(absent.message).toBe('Topic has no handler')
    expect<boolean>(own instanceof NoHandlerError).toBe(true)
    expect<boolean>(stopped instanceof ShardDownError).toBe(true)
    expect<boolean>(stopped instanceof ShardStoppedError).toBe(true)
    expect<string>(nested.message).toBe('Shard is down')
    expect<boolean>(nested instanceof ShardDownError).toBe(false)
  })
})
