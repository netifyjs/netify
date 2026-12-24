import { afterEach, describe, expect, test } from 'bun:test'

import { Gateway } from '../../../../src/index.ts'
import { type LogEntry, MemoryLogger } from '../../../fixtures/logger/index.ts'
import { createChannel } from '../../../fixtures/plain/index.ts'
import { LocalShards } from '../../../fixtures/shards/index.ts'

let shards: LocalShards | null = null

afterEach(async (): Promise<void> => {
  await shards?.close()
  shards = null
})

describe('RemoteDirectory', (): void => {
  test('tells a shard about a topic again after its link was full', async (): Promise<void> => {
    shards = new LocalShards(2)
    const first = await shards.open(0, { maxBacklog: 200_000 })
    const second = await shards.open(1)
    const near = new Gateway(first)
    const far = new Gateway(second)
    await LocalShards.until((): boolean => first.stats.received > 1)
    await Bun.sleep(50)

    const heard: string[] = []
    first.bytes.onRelay((topic: string): void => {
      heard.push(topic)
    })
    for (let index = 0; index < 20; index++) {
      first.bytes.send(1, 'noise', new Uint8Array(50_000))
    }

    const before = first.stats.shed
    near.subscribe(createChannel(), 'forest')
    const shed = first.stats.shed - before
    await Bun.sleep(1500)
    far.publish('forest', new Uint8Array([1]))
    await LocalShards.until((): boolean => heard.length > 0, 500)

    expect<number>(shed).toBe(1)
    expect<string[]>(heard).toEqual(['forest'])
  })

  test('relays everything to a shard with too many topics', async (): Promise<void> => {
    shards = new LocalShards(2)
    const [first, second] = await shards.openAll()
    if (!first || !second) throw new Error('Shards are missing')

    const logger = new MemoryLogger()
    const near = new Gateway(first, { maxRemoteTopicsPerShard: 2, logger })
    const far = new Gateway(second)
    await LocalShards.until((): boolean => first.stats.received > 1)
    for (const topic of ['forest', 'desert', 'swamp', 'castle']) {
      far.subscribe(createChannel(), topic)
    }
    await Bun.sleep(50)

    const heard: string[] = []
    second.bytes.onRelay((topic: string): void => {
      heard.push(topic)
    })
    near.publish('forest', new Uint8Array([1]))
    near.publish('castle', new Uint8Array([1]))
    await LocalShards.until((): boolean => heard.length > 1, 500)

    expect<string[]>(heard).toEqual(['forest', 'castle'])
    expect<string[]>(
      logger.entries.map((entry: LogEntry): string => entry.message),
    ).toEqual(['Shard has too many topics'])
  })
})
