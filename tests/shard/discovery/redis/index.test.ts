import { afterAll, describe, expect, test } from 'bun:test'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { RedisClient } from 'bun'

import { Runtime } from '../../../../src/runtime/index.ts'
import { RedisDiscovery, ShardLink } from '../../../../src/shard/index.ts'
import { MemoryLogger } from '../../../fixtures/logger/index.ts'

const url = Runtime.isBun ? (Bun.env['REDIS_URL'] ?? '') : ''
const base = mkdtempSync(join(tmpdir(), 'netify-redis-'))
const redis = url === '' ? null : new RedisClient(url)
const cluster = `test-${crypto.randomUUID()}`

afterAll((): void => {
  redis?.close()
  rmSync(base, { recursive: true, force: true })
})

/**
 * Opens a link that claims the lowest free id
 * @param client where the cluster is kept
 * @param name socket file name
 */
const open = (client: RedisClient, name: string): Promise<ShardLink> =>
  ShardLink.open({
    discovery: new RedisDiscovery({
      redis: client,
      cluster,
      lease: 300,
      logger: new MemoryLogger(),
    }),
    address: { unix: join(base, `${name}.sock`) },
    secret: 'forest',
    refresh: 50,
    logger: new MemoryLogger(),
  })

describe.skipIf(redis === null)('RedisDiscovery', (): void => {
  test('hands out free ids, frees them on leave and fences a shard whose id was taken', async (): Promise<void> => {
    const client = redis ?? new RedisClient()
    const first = await open(client, 'a')
    const second = await open(client, 'b')
    await Bun.sleep(150)
    const both = [...second.members.ids]

    await second.close()
    const third = await open(client, 'c')
    await client.send('HDEL', [`netify:{${cluster}}:leases`, String(third.id)])
    for (let attempt = 0; attempt < 100 && !third.members.isFenced; attempt++) {
      await Bun.sleep(10)
    }

    expect<number[]>([first.id, second.id, third.id]).toEqual([0, 1, 1])
    expect<number[]>(both).toEqual([0, 1])
    expect<boolean>(third.members.isFenced).toBe(true)
    expect<boolean>(first.members.isFenced).toBe(false)
    await first.close()
    await third.close()
  })
})

describe('RedisDiscovery validation and cluster keys', (): void => {
  test('rejects invalid cluster names and declares every key in KEYS', async (): Promise<void> => {
    const calls: { readonly command: string; readonly args: string[] }[] = []
    const stub = {
      /**
       * Records Redis commands and simulates hash-backed lease replies
       * @param command Redis command name
       * @param args command arguments
       */
      send: (command: string, args: string[]): Promise<unknown> => {
        calls.push({ command, args })
        const script = args[0] ?? ''
        if (script.includes('ZRANGEBYSCORE') && script.includes('HSET')) {
          return Promise.resolve(0)
        }

        if (script.includes('ZRANGE')) {
          return Promise.resolve([
            JSON.stringify({
              id: 0,
              address: { hostname: '127.0.0.1', port: 9000 },
              instance: 'inst-1',
            }),
          ])
        }

        return Promise.resolve(1)
      },
    } as unknown as RedisClient

    for (const bad of ['', 'bad{name', 'bad}name', '{cluster}']) {
      expect<() => RedisDiscovery>(
        (): RedisDiscovery =>
          new RedisDiscovery({
            /**
             * Mock client
             */
            redis: stub,
            /**
             * Invalid cluster identifier
             */
            cluster: bad,
          }),
      ).toThrow('Cluster name is invalid')
    }

    const discovery = new RedisDiscovery({
      /**
       * Mock client
       */
      redis: stub,
      /**
       * Plain cluster identifier
       */
      cluster: 'alpha',
      /**
       * Lease length in ms
       */
      lease: 1000,
      /**
       * Silent test logger
       */
      logger: new MemoryLogger(),
    })

    const claimed = await discovery.join({
      /**
       * Let Redis assign an id
       */
      id: null,
      /**
       * Cluster shard limit
       */
      limit: 4,
      /**
       * Advertised address
       */
      address: { hostname: '127.0.0.1', port: 9000 },
      /**
       * Process id
       */
      instance: 'inst-1',
    })
    const listed = await discovery.members()
    await discovery.leave()

    expect<number>(claimed).toBe(0)
    expect<number>(listed.length).toBe(1)
    expect<number>(calls.length).toBe(3)
    for (const call of calls) {
      expect<string>(call.command).toBe('EVAL')
      expect<string | undefined>(call.args[1]).toBe('2')
      expect<string | undefined>(call.args[2]).toBe('netify:{alpha}:members')
      expect<string | undefined>(call.args[3]).toBe('netify:{alpha}:leases')
      expect<boolean>((call.args[0] ?? '').includes('ARGV[1] ..')).toBe(false)
    }
  })
})
