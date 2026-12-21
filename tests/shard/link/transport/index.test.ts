import { afterEach, describe, expect, test } from 'bun:test'

import { LinkCipher } from '../../../../src/shard/cipher/index.ts'
import type { LinkPeer } from '../../../../src/shard/link/peer/index.ts'
import type { ShardLink } from '../../../../src/shard/index.ts'
import { caught } from '../../../fixtures/rejection/index.ts'
import { LocalShards } from '../../../fixtures/shards/index.ts'

/**
 * What the tests reach for inside a link
 */
type Insides = {
  /**
   * Holds the connections
   */
  readonly transport: {
    /**
     * One per shard
     */
    readonly connections: Map<number, LinkPeer>

    /**
     * Hangs up on a shard
     */
    disconnect(shard: number): void
  }
}

let shards: LocalShards | null = null

afterEach(async (): Promise<void> => {
  await shards?.close()
  shards = null
})

/**
 * The live connection to another shard
 * @param link whose connection
 * @param shard the other end
 */
const peerOf = (link: ShardLink, shard: number): LinkPeer => {
  const { transport } = link as unknown as Insides
  const peer = transport.connections.get(shard)
  if (peer === undefined) throw new Error('Shard is not connected')

  return peer
}

describe('PeerTransport', (): void => {
  test('redials a shard whose cipher ran out and keeps talking to the others', async (): Promise<void> => {
    shards = new LocalShards(3)
    const [first, second, third] = await shards.openAll()
    if (!first || !second || !third) throw new Error('Shards are missing')

    const heard: string[] = []
    second.on('chat', (data: unknown): void => {
      heard.push(`1 ${String(data)}`)
    })
    third.on('chat', (data: unknown): void => {
      heard.push(`2 ${String(data)}`)
    })
    first.send(1, 'chat', 'hi')
    first.send(2, 'chat', 'hi')
    await LocalShards.until((): boolean => heard.length === 2)

    const spent = new LinkCipher(new Uint8Array(32))
    Object.assign(spent, { counter: LinkCipher.maxCounter })
    peerOf(first, 1).cipher = spent
    first.send(1, 'chat', 'lost')
    await Bun.sleep(100)
    first.send(1, 'chat', 'back')
    first.send(2, 'chat', 'still here')
    await LocalShards.until((): boolean => heard.length === 4, 1000)

    expect<string[]>(heard.slice(2).sort()).toEqual(['1 back', '2 still here'])
    expect<number>(first.stats.drops).toBe(1)
  })

  test('keeps requests on a new dial apart from the one it replaced', async (): Promise<void> => {
    shards = new LocalShards(2)
    const [first, second] = await shards.openAll()
    if (!first || !second) throw new Error('Shards are missing')

    second.handle('ping', (): string => 'pong')
    const before = first.request<string>(1, 'ping', null)
    const { transport } = first as unknown as Insides
    transport.disconnect(1)
    const after = first.request<string>(1, 'ping', null)

    expect<string>((await caught(before)).message).toBe('Shard is down')
    expect<string>(await after).toBe('pong')
  })
})
