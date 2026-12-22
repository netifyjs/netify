import { afterEach, describe, expect, test } from 'bun:test'

import { Runtime } from '../../../../src/runtime/index.ts'
import { type LogEntry, MemoryLogger } from '../../../fixtures/logger/index.ts'
import { LegacyShard } from '../../../fixtures/legacy/index.ts'
import { caught } from '../../../fixtures/rejection/index.ts'
import { LocalShards } from '../../../fixtures/shards/index.ts'

let shards: LocalShards | null = null
let listener: LegacyShard | null = null

afterEach(async (): Promise<void> => {
  listener?.close()
  listener = null
  await shards?.close()
  shards = null
})

describe('LinkFormat', (): void => {
  test('says so once shards serialise in ways that do not match', async (): Promise<void> => {
    shards = new LocalShards(2)
    const [here, there] = shards.peers
    if (!here || !there || !('unix' in here && 'unix' in there)) {
      throw new Error('Peers are missing')
    }

    const refusal = Uint8Array.of(4, 3)
    listener = new LegacyShard(there.unix, refusal)
    const logger = new MemoryLogger()
    const link = await shards.open(0, { logger })
    const first = await caught(link.request<null>(1, 'any', null))
    await Bun.sleep(60)
    const second = await caught(link.request<null>(1, 'any', null))
    const [bun, node] = [0x16, 0x26]
    const other = await LegacyShard.dial(here.unix, Runtime.isBun ? node : bun)
    const same = await LegacyShard.dial(here.unix, Runtime.isBun ? bun : node)

    expect<string[]>([first.message, second.message]).toEqual([
      'Link format does not match',
      'Link format does not match',
    ])
    expect<string[]>(
      logger.entries.map((entry: LogEntry): string => entry.message),
    ).toEqual(['Shard runs on another runtime'])
    expect<number[]>([...other]).toEqual([...refusal])
    expect<number[]>([...same]).toEqual([5, 6])
  })
})
