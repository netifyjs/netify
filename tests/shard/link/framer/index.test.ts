import { afterEach, describe, expect, test } from 'bun:test'

import type { ShardMessage } from '../../../../src/shard/envelope/index.ts'
import { LegacyShard } from '../../../fixtures/legacy/index.ts'
import { LocalShards } from '../../../fixtures/shards/index.ts'

let shards: LocalShards | null = null
let legacy: LegacyShard | null = null

afterEach(async (): Promise<void> => {
  legacy?.close()
  legacy = null
  await shards?.close()
  shards = null
})

describe('LinkFramer', (): void => {
  test('keeps messages and relayed bytes in order while it dials', async (): Promise<void> => {
    shards = new LocalShards(2)
    const [first, second] = await shards.openAll()
    if (!first || !second) throw new Error('Shards are missing')

    const heard: string[] = []
    second
      .on('note', (data: unknown): void => {
        heard.push(String(data))
      })
      .handle('double', (data: unknown): number => Number(data) * 2)
      .handle('broken', (): never => {
        throw new Error('Shop is shut')
      })
    second.bytes.on('bytes', (bytes: Uint8Array): void => {
      heard.push(String(bytes[0]))
    })
    first.send(1, 'note', 1)
    first.bytes.send(1, 'bytes', Uint8Array.of(2))
    first.send(1, 'note', 3)
    const doubled = first.request<number>(1, 'double', 4)
    const broken = first
      .request<number>(1, 'broken', null)
      .catch((error: unknown): string => String(error))
    first.bytes.send(1, 'bytes', Uint8Array.of(4))

    expect<unknown[]>(await Promise.all([doubled, broken])).toEqual([
      8,
      'Error: Shop is shut',
    ])
    await LocalShards.until((): boolean => heard.length === 4)
    expect<string[]>(heard).toEqual(['1', '2', '3', '4'])
    expect<number | null>(first.members.versionOf(1)).toBe(6)
  })

  test('sheds messages past the dial limit while it dials', async (): Promise<void> => {
    shards = new LocalShards(2)
    const [first] = await shards.openAll()
    if (!first) throw new Error('Shards are missing')

    let queued = 0
    for (let index = 0; index < 5000; index++) {
      if (index % 100 === 0) first.bytes.send(1, 'bytes', Uint8Array.of(1))
      if (first.send(1, 'note', index)) queued += 1
    }

    expect<number>(queued).toBe(4096)
  })

  test('talks to a shard on the protocol before', async (): Promise<void> => {
    shards = new LocalShards(2)
    const [here, there] = shards.peers
    if (!here || !there || !('unix' in here && 'unix' in there)) {
      throw new Error('Peers are missing')
    }

    legacy = new LegacyShard(there.unix)
    const link = await shards.open(0)
    link.handle('double', (data: unknown): number => Number(data) * 2)
    const question: ShardMessage = {
      kind: 'request',
      from: 1,
      to: 0,
      topic: 'double',
      id: 7,
      data: 21,
      error: null,
    }
    const welcome = await LegacyShard.dial(here.unix, 5, [question])
    await LocalShards.until((): boolean => legacy?.messages.length === 1)

    expect<number[]>([...welcome]).toEqual([5, 5])
    expect<number | null>(link.members.versionOf(1)).toBe(5)
    expect<ShardMessage[]>(legacy.messages).toEqual([
      { ...question, kind: 'reply', from: 0, to: 1, data: 42 },
    ])
  })
})
