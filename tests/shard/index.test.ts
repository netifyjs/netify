import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import { existsSync, mkdtempSync, rmSync, statSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import {
  Bootstrap,
  type ConnectCallOptions,
  type ConnectOptions,
} from '../../src/tcp/index.ts'
import type { Channel, ChannelSetup } from '../../src/channel/index.ts'
import { Cluster } from '../../src/cluster/index.ts'
import {
  ShardLink,
  ShardMap,
  ShardStoppedError,
} from '../../src/shard/index.ts'
import { LinkHandoff } from '../../src/shard/link/handoff/index.ts'
import { type LogEntry, MemoryLogger } from '../fixtures/logger/index.ts'
import { caught } from '../fixtures/rejection/index.ts'
import { TestPorts } from '../fixtures/ports/index.ts'

const port = await new TestPorts().take()

let cluster: Cluster | null = null

/**
 * Sends one command to a shard and reads its answer, or null
 * @param shard which one to ask
 * @param line command for the fixture
 */
const ask = async (shard: number, line: string): Promise<string | null> => {
  const answer = Promise.withResolvers<string | null>()

  try {
    const socket = await Bun.connect({
      hostname: '127.0.0.1',
      port: port + shard,
      socket: {
        /**
         * First line back is the answer
         */
        data: (client, bytes: Uint8Array): void => {
          answer.resolve(new TextDecoder().decode(bytes).trim())
          client.end()
        },
      },
    })
    socket.write(line)
  } catch {
    answer.resolve(null)
  }

  return answer.promise
}

/**
 * Polls for the shard
 * @param shard which one to ask
 * @param line command for the fixture
 */
const askReady = async (
  shard: number,
  line: string,
): Promise<string | null> => {
  for (let attempt = 0; attempt < 200; attempt++) {
    const answer = await ask(shard, line)
    if (answer !== null) return answer
    await Bun.sleep(20)
  }

  return null
}

beforeAll(async (): Promise<void> => {
  cluster = new Cluster({
    script: `${import.meta.dirname}/../fixtures/shard/index.ts`,
    workers: 3,
    env: { PORT: String(port) },
  }).start()

  await Promise.all([0, 1, 2].map((shard: number) => askReady(shard, 'heard')))
})

afterAll(async (): Promise<void> => {
  await cluster?.stop()
})

describe('ShardMap', (): void => {
  test('maps keys to shards and ports', (): void => {
    const map = new ShardMap({ count: 4, port: 7000 })

    expect<number>(map.shardOf(6)).toBe(2)
    expect<number>(map.shardOf(-1)).toBe(3)
    expect<number>(map.shardOf('forest')).toBe(map.shardOf('forest'))
    expect<number>(map.portFor(5)).toBe(7001)
    expect<() => number>(() => map.portOf(4)).toThrow('Shard is invalid')
    expect<() => ShardMap>(() => new ShardMap({ count: 0 })).toThrow(
      'Shard count is invalid',
    )
  })
})

describe('ShardLink', (): void => {
  test('talks to peers over TCP', async (): Promise<void> => {
    const base = await new TestPorts().take()
    const peers = [
      { hostname: '127.0.0.1', port: base },
      { hostname: '127.0.0.1', port: base + 1 },
      { hostname: '127.0.0.1', port: base + 2 },
    ]
    const first = await ShardLink.open({ id: 0, peers })
    const second = await ShardLink.open({ id: 1, peers })
    second.handle('add', (data: unknown): number => Number(data) + 1)
    first.handle('double', (data: unknown): number => Number(data) * 2)

    const answers = await Promise.all(
      Array.from({ length: 100 }, (_: unknown, index: number) =>
        first.request<number>(1, 'add', index),
      ),
    )
    const own = await first.request<number>(0, 'double', 21)
    const missing = await caught(first.request<number>(2, 'add', 1))
    const send = (): void => {
      first.send(ShardLink.maxShards, 'add', 1)
    }

    expect<number | undefined>(answers[99]).toBe(100)
    expect<number>(own).toBe(42)
    expect<string>(missing.message).toBe('Shard is down')
    expect<boolean>(missing instanceof ShardStoppedError).toBe(true)
    expect<boolean>(first.send(3, 'add', 1)).toBe(false)
    expect<() => void>(send).toThrow('Shard is invalid')
    await first.close()
    await second.close()
  })

  test('fails waiting requests once a shard goes away', async (): Promise<void> => {
    const base = await new TestPorts().take()
    const peers = [
      { hostname: '127.0.0.1', port: base },
      { hostname: '127.0.0.1', port: base + 1 },
    ]
    const first = await ShardLink.open({ id: 0, peers, timeout: 5000 })
    const second = await ShardLink.open({ id: 1, peers })
    const never = Promise.withResolvers<never>()
    second.handle('slow', (): Promise<never> => never.promise)
    await first.request<number>(1, 'missing', null).catch((): null => null)

    const started = performance.now()
    const waiting = caught(first.request<number>(1, 'slow', null))
    await second.close()
    const error = await waiting

    expect<string>(error.message).toBe('Shard is down')
    expect<number>(performance.now() - started).toBeLessThan(1000)
    await first.close()
  })

  test('keeps relayed bytes in order with messages and drops sends to a shard that failed a moment ago', async (): Promise<void> => {
    const base = await new TestPorts().take()
    const peers = [
      { hostname: '127.0.0.1', port: base },
      { hostname: '127.0.0.1', port: base + 1 },
    ]
    const first = await ShardLink.open({ id: 0, peers })
    const second = await ShardLink.open({ id: 1, peers })
    const heard: string[] = []
    const lost: number[] = []
    second.on('note', (data: unknown): void => {
      heard.push(String(data))
    })
    second.bytes.onRelay(
      (topic: string, bytes: Uint8Array, from: number): void => {
        heard.push(
          `${topic} ${new TextDecoder().decode(bytes)} ${String(from)}`,
        )
      },
    )
    first.events.on('lost', (shard: number): void => {
      lost.push(shard)
    })

    const sent = first.send(1, 'note', 'one')
    first.bytes.relay([1], 'forest', new TextEncoder().encode('two'))
    first.bytes.relay([1], 'forest', new Uint8Array(2000).fill(51))
    first.send(1, 'note', 'four')
    while (heard.length < 4) await Bun.sleep(5)

    await second.close()
    while (lost.length === 0) await Bun.sleep(5)
    const dropped = first.send(1, 'note', 'five')
    const reached = first.broadcast('note', 'six')
    const refused = await caught(first.request<number>(1, 'note', null))

    expect<string[]>(heard).toEqual([
      'one',
      'forest two 0',
      `forest ${'3'.repeat(2000)} 0`,
      'four',
    ])
    expect<number[]>(lost).toEqual([1])
    expect<(boolean | number)[]>([sent, dropped, reached]).toEqual([
      true,
      false,
      0,
    ])
    expect<string>(refused.message).toBe('Shard is down')
    expect<number>(first.stats.shed).toBe(3)
    await first.close()
  })

  test('sends raw bytes to keyed listeners in order with everything else and says so once the shard is gone', async (): Promise<void> => {
    const base = await new TestPorts().take()
    const peers = [
      { hostname: '127.0.0.1', port: base },
      { hostname: '127.0.0.1', port: base + 1 },
    ]
    const first = await ShardLink.open({ id: 0, peers })
    const second = await ShardLink.open({ id: 1, peers })
    const heard: string[] = []
    const lost: number[] = []
    const text = (bytes: Uint8Array): string => new TextDecoder().decode(bytes)
    second.on('note', (data: unknown): void => {
      heard.push(String(data))
    })
    second.bytes.onRelay((topic: string, bytes: Uint8Array): void => {
      heard.push(`relay ${topic} ${text(bytes)}`)
    })
    second.bytes.on('up', (bytes: Uint8Array, from: number): void => {
      heard.push(`up ${text(bytes)} ${String(from)}`)
    })
    second.bytes.on('down', (bytes: Uint8Array, from: number): void => {
      heard.push(`down ${text(bytes)} ${String(from)}`)
    })
    first.events.on('lost', (shard: number): void => {
      lost.push(shard)
    })

    const sent = [
      first.send(1, 'note', 'one'),
      first.bytes.send(1, 'up', new TextEncoder().encode('two')),
      first.bytes.send(1, 'down', new Uint8Array(3000).fill(51)),
    ]
    first.bytes.relay([1], 'up?', new TextEncoder().encode('four'))
    first.send(1, 'note', 'five')
    second.bytes.send(1, 'up', new TextEncoder().encode('six'))
    while (heard.length < 6) await Bun.sleep(5)

    second.bytes.off('up')
    first.bytes.send(1, 'up', new TextEncoder().encode('seven'))
    first.send(1, 'note', 'eight')
    while (heard.length < 8) await Bun.sleep(5)

    await second.close()
    while (lost.length === 0) await Bun.sleep(5)
    const dropped = first.bytes.send(1, 'up', new Uint8Array(1))

    expect<string[]>(heard).toEqual([
      'up six 1',
      'one',
      'up two 0',
      `down ${'3'.repeat(3000)} 0`,
      'relay up? four',
      'five',
      'relay up seven',
      'eight',
    ])
    expect<boolean[]>([...sent, dropped]).toEqual([true, true, true, false])
    expect<number>(first.stats.shed).toBe(1)
    expect<() => boolean>((): boolean =>
      first.bytes.send(1, 'up', new Uint8Array(64 * 1024 * 1024)),
    ).toThrow('Message is too large')
    await first.close()
  })

  test('requests and broadcasts to other shards and passes errors back', async (): Promise<void> => {
    expect<string | null>(await ask(0, 'request 2')).toBe('shard 2 for 0 hi')
    expect<string | null>(await ask(1, 'fail 0')).toBe('error Nope')
    expect<string | null>(await ask(1, 'missing 0')).toBe(
      'error Topic has no handler',
    )

    expect<string | null>(await ask(1, 'broadcast')).toBe('sent')
    await Bun.sleep(100)

    expect<string | null>(await ask(0, 'heard')).toBe('hello from 1')
    expect<string | null>(await ask(2, 'heard')).toBe('hello from 1')
    expect<string | null>(await ask(1, 'heard')).toBe('nothing')
  }, 15000)

  test('hands a player over once', async (): Promise<void> => {
    const token = (await ask(0, 'handoff 1')) ?? ''

    expect<string | null>(await ask(1, `claim ${token}`)).toBe(
      '{"name":"ana","level":7}',
    )
    expect<string | null>(await ask(1, `claim ${token}`)).toBe('null')
  }, 15000)

  test('lets exactly one of claim and recall win', async (): Promise<void> => {
    const base = await new TestPorts().take()
    const peers = [
      { hostname: '127.0.0.1', port: base },
      { hostname: '127.0.0.1', port: base + 1 },
      { hostname: '127.0.0.1', port: base + 2 },
    ]
    const old = await ShardLink.open({ id: 0, peers })
    const fresh = await ShardLink.open({ id: 1, peers })
    const orphaned = await ShardLink.open({ id: 2, peers })
    const player = { name: 'ana', level: 7 }
    const sent = { name: 'ana', level: 7 }

    const claimed = old.handoffs.start(1, player)
    const waiting = old.handoffs.start(1, player)
    const orphan = orphaned.handoffs.start(1, player)
    const drained = old.handoffs.drain()
    player.level = 8

    expect<typeof player | null>(
      await orphaned.handoffs.claim(claimed),
    ).toBeNull()
    await orphaned.close()
    expect<typeof player | null>(await fresh.handoffs.claim(claimed)).toEqual(
      sent,
    )
    expect<typeof player | null>(await fresh.handoffs.claim(claimed)).toBeNull()
    expect<typeof player | null>(await old.handoffs.recall(claimed)).toBeNull()
    expect<typeof player | null>(await old.handoffs.recall(waiting)).toEqual(
      sent,
    )
    expect<typeof player | null>(await fresh.handoffs.claim(waiting)).toBeNull()
    expect<string>((await caught(fresh.handoffs.claim(orphan))).message).toBe(
      'Shard is down',
    )
    expect<() => string>(() => old.handoffs.start(1, Symbol('ana'))).toThrow(
      'State is invalid',
    )
    await drained
    await old.close()
    await fresh.close()
  })

  test('finds sessions on other shards', async (): Promise<void> => {
    const base = await new TestPorts().take()
    const peers = [
      { hostname: '127.0.0.1', port: base },
      { hostname: '127.0.0.1', port: base + 1 },
    ]
    const owner = await ShardLink.open({ id: 0, peers })
    const other = await ShardLink.open({ id: 1, peers })

    owner.sessions.add('0.ana')
    expect<boolean>(await other.sessions.isOn(0, '0.ana')).toBe(true)
    expect<boolean>(await other.sessions.isOn(0, '0.bob')).toBe(false)

    expect<boolean>(owner.sessions.delete('0.ana')).toBe(true)
    expect<boolean>(await other.sessions.isOn(0, '0.ana')).toBe(false)

    await owner.close()
    expect<string>(
      (await caught(other.sessions.isOn(0, '0.ana'))).message,
    ).toBe('Shard is down')
    await other.close()
  })

  test('takes a player back once the shard that took them is replaced', async (): Promise<void> => {
    const base = await new TestPorts().take()
    const peers = [
      { hostname: '127.0.0.1', port: base },
      { hostname: '127.0.0.1', port: base + 1 },
    ]
    const old = await ShardLink.open({ id: 0, peers, timeout: 1000 })
    const taker = await ShardLink.open({ id: 1, peers })
    const player = { name: 'ana', level: 7 }

    const kept = old.handoffs.start(1, player)
    const lost = old.handoffs.start(1, player)
    const stuck = old.handoffs.start(1, player)
    await taker.handoffs.claim<typeof player>(kept)
    for (const token of [lost, stuck]) {
      await taker.request<unknown>(0, LinkHandoff.claimTopic, {
        token,
        instance: 'dead',
      })
    }

    expect<typeof player | null>(await old.handoffs.recall(kept)).toBeNull()
    expect<typeof player | null>(await old.handoffs.recall(lost)).toEqual(
      player,
    )
    expect<typeof player | null>(await old.handoffs.recall(lost)).toBeNull()
    await taker.close()
    expect<string>((await caught(old.handoffs.recall(stuck))).message).toBe(
      'Shard is down',
    )
    await old.close()
  })

  test('only talks to shards that hold the secret', async (): Promise<void> => {
    const base = await new TestPorts().take()
    const peers = [
      { hostname: '127.0.0.1', port: base },
      { hostname: '127.0.0.1', port: base + 1 },
      { hostname: '127.0.0.1', port: base + 2 },
      { hostname: '127.0.0.1', port: base + 3 },
    ]
    const options = { peers, timeout: 500, secret: 'forest' }
    const first = await ShardLink.open({ ...options, id: 0 })
    const second = await ShardLink.open({ ...options, id: 1 })
    const wrong = await ShardLink.open({ ...options, id: 2, secret: 'desert' })
    const open = await ShardLink.open({ peers, timeout: 500, id: 3 })
    first.handle('add', (data: unknown): number => Number(data) + 1)

    const start = performance.now()
    const hungUp = Promise.withResolvers<number>()
    const stranger = await Bun.connect({
      hostname: '127.0.0.1',
      port: base,
      socket: {
        /**
         * Nothing comes back
         */
        data: (): void => undefined,
        /**
         * The link gave up on it
         */
        close: (): void => {
          hungUp.resolve(performance.now() - start)
        },
      },
    })
    stranger.write(Uint8Array.of(0, 16, 0, 0))

    expect<number>(await hungUp.promise).toBeLessThan(250)

    const answer = await second.request<number>(0, 'add', 1)
    const forged = await caught(wrong.request<number>(0, 'add', 1))
    const blank = await caught(ShardLink.open({ secret: '' }))
    const bare = await caught(open.request<number>(0, 'add', 1))
    const token = second.handoffs.start(0, { name: 'ana' })
    await first.handoffs.claim<object>(token)
    await second.handoffs.drain()

    expect<number>(answer).toBe(2)
    expect<string>(forged.message).toBe('Secret does not match')
    expect<string>(bare.message).toBe('Secret does not match')
    expect<number>(first.stats.refused).toBe(0)
    expect<number>(first.stats.received).toBe(2)
    expect<number>(second.stats.handoffs).toBe(1)
    expect<number>(second.stats.claimed).toBe(1)
    expect<number>(second.stats.departing).toBe(0)
    expect<string>(blank.message).toBe('Secret is empty')
    const remote = [{ hostname: '10.0.0.1', port: base + 4 }]
    const refused = await caught(ShardLink.open({ id: 0, peers: remote }))
    const allowed = await ShardLink.open({
      id: 0,
      peers: [{ hostname: '0.0.0.0', port: base + 4 }],
      insecure: true,
    })

    expect<string>(refused.message).toBe('Secret is missing')
    await allowed.close()
    await Promise.all(
      [first, second, wrong, open].map((link: ShardLink): Promise<void> =>
        link.close(),
      ),
    )
  })

  test('leaves the socket of the link that replaced it', async (): Promise<void> => {
    const folder = mkdtempSync(join(tmpdir(), 'netify-link-'))
    const peers = [
      { unix: join(folder, 'shard-0.sock') },
      { unix: join(folder, 'shard-1.sock') },
    ]
    const old = await ShardLink.open({ id: 0, peers })
    expect<number>(statSync(join(folder, 'shard-0.sock')).mode & 0o777).toBe(
      0o600,
    )
    const fresh = await ShardLink.open({ id: 0, peers })
    const other = await ShardLink.open({ id: 1, peers })
    fresh.handle('add', (data: unknown): number => Number(data) + 1)

    await old.close()

    expect<boolean>(existsSync(join(folder, 'shard-0.sock'))).toBe(true)
    expect<number>(await other.request<number>(0, 'add', 1)).toBe(2)

    await Promise.all([fresh.close(), other.close()])
    expect<boolean>(existsSync(join(folder, 'shard-0.sock'))).toBe(false)
    rmSync(folder, {
      /**
       * The folder goes with whatever is left in it
       */
      recursive: true,
    })
  })

  test('places default local Unix sockets in an owner-only cluster directory', async (): Promise<void> => {
    const clusterId = `perm-${crypto.randomUUID().slice(0, 8)}`
    const previousCluster = Bun.env[Cluster.clusterVariable]
    const previousWorker = Bun.env[Cluster.workerVariable]
    const previousCount = Bun.env[Cluster.countVariable]
    const directory = join(tmpdir(), `netify-${clusterId}`)
    const socketPath = join(directory, '0.sock')

    Bun.env[Cluster.clusterVariable] = clusterId
    Bun.env[Cluster.workerVariable] = '0'
    Bun.env[Cluster.countVariable] = '1'
    try {
      const link = await ShardLink.open()
      expect<number>(statSync(directory).mode & 0o777).toBe(0o700)
      expect<number>(statSync(socketPath).mode & 0o777).toBe(0o600)

      await link.close()
      expect<boolean>(existsSync(socketPath)).toBe(false)
      expect<boolean>(existsSync(directory)).toBe(false)
    } finally {
      if (previousCluster === undefined) {
        Reflect.deleteProperty(Bun.env, Cluster.clusterVariable)
      } else {
        Bun.env[Cluster.clusterVariable] = previousCluster
      }

      if (previousWorker === undefined) {
        Reflect.deleteProperty(Bun.env, Cluster.workerVariable)
      } else {
        Bun.env[Cluster.workerVariable] = previousWorker
      }

      if (previousCount === undefined) {
        Reflect.deleteProperty(Bun.env, Cluster.countVariable)
      } else {
        Bun.env[Cluster.countVariable] = previousCount
      }
    }
  })

  test('keeps frames whole and in step at every size, sealed or not', async (): Promise<void> => {
    const base = await new TestPorts().take()
    const sizes = [1, 1018, 1019, 1020, 4096, 70_000, 600_000, 3]

    for (const secret of [undefined, 'hush']) {
      const peers = [
        { hostname: '127.0.0.1', port: base },
        { hostname: '127.0.0.1', port: base + 1 },
      ]
      const options = secret === undefined ? { insecure: true } : { secret }
      const first = await ShardLink.open({ id: 0, peers, ...options })
      const second = await ShardLink.open({ id: 1, peers, ...options })
      const heard: number[] = []
      second.bytes.on('blob', (bytes: Uint8Array): void => {
        heard.push(
          bytes.every((value: number): boolean => value === 7)
            ? bytes.length
            : -1,
        )
      })

      for (const size of sizes) {
        first.bytes.send(1, 'blob', new Uint8Array(size).fill(7))
      }

      while (heard.length < sizes.length) await Bun.sleep(5)

      expect<number[]>(heard).toEqual(sizes)
      await Promise.all([first.close(), second.close()])
    }
  })

  test('logs a throwing listener and still delivers the rest of the batch', async (): Promise<void> => {
    const base = await new TestPorts().take()
    const peers = [
      { hostname: '127.0.0.1', port: base },
      { hostname: '127.0.0.1', port: base + 1 },
    ]
    const logger = new MemoryLogger()
    const first = await ShardLink.open({ id: 0, peers })
    const second = await ShardLink.open({ id: 1, peers, logger })
    const heard: string[] = []
    second
      .on('note', (data: unknown): void => {
        if (data === 'bad') throw new Error('Listener broke')
        heard.push(String(data))
      })
      .handle('add', (data: unknown): number => Number(data) + 1)

    first.send(1, 'note', 'one')
    first.send(1, 'note', 'bad')
    const answer = first.request<number>(1, 'add', 1)
    first.send(1, 'note', 'two')

    expect<number>(await answer).toBe(2)
    while (heard.length < 2) await Bun.sleep(5)

    expect<string[]>(heard).toEqual(['one', 'two'])
    expect<string[]>(
      logger.entries.map((entry: LogEntry): string => entry.message),
    ).toEqual(['Shard listener failed'])
    await Promise.all([first.close(), second.close()])
  })

  test('sends what was queued before it closes', async (): Promise<void> => {
    const base = await new TestPorts().take()
    const peers = [
      { hostname: '127.0.0.1', port: base },
      { hostname: '127.0.0.1', port: base + 1 },
    ]
    const first = await ShardLink.open({ id: 0, peers })
    const second = await ShardLink.open({ id: 1, peers })
    const heard: string[] = []
    second.on('note', (data: unknown): void => {
      heard.push(String(data))
    })
    await first.request<number>(1, 'missing', null).catch((): null => null)

    first.send(1, 'note', 'last')
    first.bytes.send(1, 'blob', new Uint8Array(4))
    await first.close()
    while (heard.length === 0) await Bun.sleep(5)

    expect<string[]>(heard).toEqual(['last'])
    await second.close()
  })

  test('keeps working after a rolling reload', async (): Promise<void> => {
    await cluster?.reload('stop-first')

    expect<string | null>(await askReady(0, 'request 2')).toBe(
      'shard 2 for 0 hi',
    )
  }, 30000)

  test('refuses non-loopback bind without a secret', async (): Promise<void> => {
    const port = await new TestPorts().take()
    const firstError = await ShardLink.open({
      id: 0,
      peers: [{ hostname: '0.0.0.0', port }],
    }).catch((error: unknown): unknown => error)
    expect<string>(firstError instanceof Error ? firstError.message : '').toBe(
      'Secret is missing',
    )

    const secondError = await ShardLink.open({
      id: 0,
      peers: [{ hostname: '::', port: port + 1 }],
    }).catch((error: unknown): unknown => error)
    expect<string>(
      secondError instanceof Error ? secondError.message : '',
    ).toBe('Secret is missing')
  })

  test('sends a compact error reply for oversized or unserialisable replies', async (): Promise<void> => {
    const base = await new TestPorts().take()
    const peers = [
      { hostname: '127.0.0.1', port: base },
      { hostname: '127.0.0.1', port: base + 1 },
    ]
    const logger = new MemoryLogger()
    const first = await ShardLink.open({
      id: 0,
      peers,
      maxMessageSize: 512,
      timeout: 2000,
      logger,
    })
    const second = await ShardLink.open({
      id: 1,
      peers,
      maxMessageSize: 512,
      timeout: 2000,
      logger,
    })

    second.handle('huge', (): Uint8Array => new Uint8Array(2048))
    second.handle('bad', (): unknown => (): void => undefined)

    const oversized = await caught(first.request<unknown>(1, 'huge', null))
    const unserialisable = await caught(first.request<unknown>(1, 'bad', null))

    expect<string>(oversized.message).toBe('Message is too large')
    expect<string>(unserialisable.message).toBe(
      'Message could not be serialised',
    )
    await Promise.all([first.close(), second.close()])
  })

  test('aborts in-flight peer dials on timeout and close', async (): Promise<void> => {
    const base = await new TestPorts().take()
    const peers = [
      { hostname: '127.0.0.1', port: base },
      { hostname: '127.0.0.1', port: base + 1 },
    ]
    const signals: AbortSignal[] = []
    const descriptor = Object.getOwnPropertyDescriptor(
      Bootstrap.prototype,
      'connect',
    )

    Bootstrap.prototype.connect = function connect(
      _address: ConnectOptions,
      options?: ConnectCallOptions | ChannelSetup | null,
    ): Promise<Channel> {
      const signal = typeof options === 'function' ? undefined : options?.signal
      if (signal !== undefined) signals.push(signal)

      const pending = Promise.withResolvers<Channel>()
      signal?.addEventListener(
        'abort',
        (): void => {
          pending.reject(new Error('Connect aborted'))
        },
        {
          /**
           * Fires at most once
           */
          once: true,
        },
      )
      return pending.promise
    }

    try {
      const timed = await ShardLink.open({
        /**
         * Local shard id
         */
        id: 0,
        /**
         * Cluster peer addresses
         */
        peers,
        /**
         * Short dial timeout for the test
         */
        timeout: 40,
      })
      timed.send(1, 'ping', 1)
      expect<number>(signals.length).toBe(1)
      expect<boolean>(signals[0]?.aborted ?? false).toBe(false)

      await Bun.sleep(80)
      expect<boolean>(signals[0]?.aborted ?? false).toBe(true)
      await timed.close()

      const closing = await ShardLink.open({
        /**
         * Local shard id
         */
        id: 0,
        /**
         * Cluster peer addresses
         */
        peers,
        /**
         * Long timeout so close triggers the abort
         */
        timeout: 5000,
      })
      closing.send(1, 'ping', 1)
      expect<number>(signals.length).toBe(2)
      expect<boolean>(signals[1]?.aborted ?? false).toBe(false)

      await closing.close()
      expect<boolean>(signals[1]?.aborted ?? false).toBe(true)
    } finally {
      if (descriptor !== undefined) {
        Object.defineProperty(Bootstrap.prototype, 'connect', descriptor)
      }
    }
  })
})
