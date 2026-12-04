import { describe, expect, test } from 'bun:test'

import { ServerBootstrap } from '../../../src/bootstrap/index.ts'
import type { Channel } from '../../../src/channel/index.ts'
import { Gateway, ShardLink } from '../../../src/shard/index.ts'
import { Harness } from '../../fixtures/harness/index.ts'

/**
 * Connects a raw client and resolves with the first bytes it reads
 * @param port where the shard listens
 */
const listen = async (
  port: number,
): Promise<{ readonly first: Promise<string>; readonly close: () => void }> => {
  const first = Promise.withResolvers<string>()
  const socket = await Bun.connect({
    hostname: '127.0.0.1',
    port,
    socket: {
      /**
       * Keeps the first read
       */
      data: (_: unknown, bytes: Uint8Array): void => {
        first.resolve(new TextDecoder().decode(bytes))
      },
    },
  })

  return {
    first: first.promise,
    close: (): void => {
      socket.end()
    },
  }
}

describe('Gateway', (): void => {
  test('reaches subscribers on another shard and skips shards with none', async (): Promise<void> => {
    const base = 23000 + Math.floor(Math.random() * 1000)
    const peers = [
      { hostname: '127.0.0.1', port: base },
      { hostname: '127.0.0.1', port: base + 1 },
    ]
    const links = [
      await ShardLink.open({ id: 0, peers }),
      await ShardLink.open({ id: 1, peers }),
    ] as const
    const world = new Gateway(links[0])
    const gateway = new Gateway(links[1])
    const subscribed = Promise.withResolvers<Channel>()

    const server = await new ServerBootstrap()
      .childHandler((channel: Channel): void => {
        gateway.subscribe(channel, 'forest')
        subscribed.resolve(channel)
      })
      .bind({ hostname: '127.0.0.1', port: 0 })
    const client = await listen(server.port)
    const channel = await subscribed.promise

    const local = world.publish('forest', new TextEncoder().encode('tick'))

    expect<number>(local).toBe(0)
    expect<string>(await client.first).toBe('tick')
    expect<number>(gateway.subscriberCount('forest')).toBe(1)
    expect<boolean>(gateway.unsubscribe(channel, 'forest')).toBe(true)
    expect<boolean>(gateway.isSubscribed(channel, 'forest')).toBe(false)

    await Bun.sleep(50)
    const relayed = links[0].stats.sent
    world.publish('forest', new TextEncoder().encode('tock'))
    world.publish('desert', new TextEncoder().encode('tock'))

    expect<number>(links[0].stats.sent).toBe(relayed)

    client.close()
    await server.close()
    await Promise.all(
      links.map((link: ShardLink): Promise<void> => link.close()),
    )
  })

  test('copies frames, drops empty topics and takes one per link', async (): Promise<void> => {
    const link = await ShardLink.open()
    const gateway = new Gateway(link)
    const first = new Harness()
    const second = new Harness()
    const scratch = new TextEncoder().encode('one')
    await Promise.all([first.ready, second.ready])

    gateway.subscribe(first.channel, 'forest')
    gateway.subscribe(second.channel, 'lobby')
    gateway.publish('forest', scratch)
    scratch.set(new TextEncoder().encode('two'))
    gateway.publish('lobby', scratch)
    await Bun.sleep(0)
    await first.channel.close()
    await first.channel.closed

    expect<string>(first.transport.text()).toBe('one')
    expect<string>(second.transport.text()).toBe('two')
    expect<number>(gateway.topicCount).toBe(1)
    expect<() => Gateway>((): Gateway => new Gateway(link)).toThrow(
      'Link already has a gateway',
    )

    await link.close()
    const local = gateway.publish('lobby', new TextEncoder().encode('!'))
    await Bun.sleep(0)

    expect<number>(local).toBe(1)
    expect<number>(gateway.stats.published).toBe(3)
    expect<number>(gateway.stats.delivered).toBe(3)
    expect<string>(second.transport.text()).toBe('two!')
    gateway.close()
  })

  test('sends one write per player per tick', async (): Promise<void> => {
    const link = await ShardLink.open()
    const gateway = new Gateway(link)
    const server = await new ServerBootstrap()
      .childHandler((channel: Channel): void => {
        gateway.subscribe(channel, 'lobby')
        gateway.subscribe(channel, 'forest')
      })
      .bind({ hostname: '127.0.0.1', port: 0 })
    const client = await listen(server.port)

    while (gateway.subscriberCount('forest') === 0) await Bun.sleep(5)

    expect<number>(gateway.publish('lobby', new Uint8Array([104, 105]))).toBe(1)
    expect<number>(gateway.publish('forest', new Uint8Array([33]))).toBe(1)
    expect<string>(await client.first).toBe('hi!')

    client.close()
    await server.close()
    await link.close()
  })
})
