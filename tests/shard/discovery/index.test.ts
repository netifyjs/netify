import { afterEach, describe, expect, test } from 'bun:test'
import { mkdtempSync, rmSync } from 'node:fs'
import { writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { LinkHandshake } from '../../../src/shard/handshake/index.ts'
import {
  DnsDiscovery,
  FileDiscovery,
  ShardLink,
} from '../../../src/shard/index.ts'
import { MemoryLogger, type LogEntry } from '../../fixtures/logger/index.ts'
import { caught } from '../../fixtures/rejection/index.ts'

const folders: string[] = []

afterEach((): void => {
  for (const folder of folders.splice(0)) {
    rmSync(folder, { recursive: true, force: true })
  }
})

/**
 * A fresh folder for sockets and lists
 */
const folder = (): string => {
  const made = mkdtempSync(join(tmpdir(), 'netify-discovery-'))
  folders.push(made)
  return made
}

describe('LinkHandshake', (): void => {
  test('agrees on the newest version both sides speak', (): void => {
    const newest = LinkHandshake.maxVersion

    expect<number | null>(LinkHandshake.agree(1, 255)).toBe(newest)
    expect<number | null>(LinkHandshake.agree(newest, newest)).toBe(newest)
    expect<number | null>(LinkHandshake.agree(newest + 1, 255)).toBeNull()
    expect<number | null>(
      LinkHandshake.agree(0, LinkHandshake.minVersion - 1),
    ).toBeNull()
  })
})

describe('Discovery', (): void => {
  test('reads ids from pod names and refuses broken lists', async (): Promise<void> => {
    const path = join(folder(), 'shards.json')
    const discovery = new FileDiscovery({ path })
    await discovery.join({
      id: 0,
      address: { unix: 'a' },
      instance: 'x',
      limit: 4,
    })

    await writeFile(path, JSON.stringify([{ id: 9, address: { unix: 'a' } }]))
    const outside = await caught(discovery.members())
    await writeFile(path, JSON.stringify([{ id: 0, address: { port: 1 } }]))
    const broken = await caught(discovery.members())

    expect<number | null>(
      DnsDiscovery.ordinal('game-12.game.default.svc'),
    ).toBe(12)
    expect<number | null>(DnsDiscovery.ordinal('game.default.svc')).toBeNull()
    expect<string>(outside.message).toBe('Shard list is invalid')
    expect<string>(broken.message).toBe('Shard list is invalid')
  })

  test('tells links about shards that join and leave, and holds replies for new ones', async (): Promise<void> => {
    const base = folder()
    const path = join(base, 'shards.json')
    const sockets = [join(base, '0.sock'), join(base, '1.sock')]
    const write = (count: number): Promise<void> =>
      writeFile(
        path,
        JSON.stringify(
          sockets.slice(0, count).map((unix: string, id: number) => ({
            id,
            address: { unix },
          })),
        ),
      )
    const logger = new MemoryLogger()
    const fail = (): void => {
      throw new Error('Listener broke')
    }
    const open = (id: number): Promise<ShardLink> =>
      ShardLink.open({
        id,
        discovery: new FileDiscovery({ path }),
        address: { unix: sockets[id] ?? '' },
        secret: 'forest',
        refresh: 50,
        logger,
      })
    await write(1)
    const first = await open(0)
    const joined: number[] = []
    const left: number[] = []
    first.events.on('join', fail)
    first.events.on('leave', fail)
    first.events.on('close', fail)
    first.events.on('join', (shard: number): void => {
      joined.push(shard)
    })
    first.events.on('leave', (shard: number): void => {
      left.push(shard)
    })
    first.handle('name', (): string => 'first')

    await write(2)
    const second = await open(1)
    const name = await second.request<string>(0, 'name', null)
    await write(1)
    for (
      let attempt = 0;
      attempt < 100 && (left.length === 0 || !second.members.isFenced);
      attempt++
    ) {
      await Bun.sleep(10)
    }

    expect<string>(name).toBe('first')
    expect<number[]>(joined).toEqual([1])
    expect<number[]>(left).toEqual([1])
    expect<readonly number[]>(first.members.ids).toEqual([0])
    expect<boolean>(second.members.isFenced).toBe(true)
    first.sessions.add('a')
    await first.close()
    await second.close()

    const failed = logger.entries.filter(
      (entry: LogEntry): boolean => entry.message === 'Shard listener failed',
    )
    expect<number>(failed.length).toBe(3)
    expect<number>(first.sessions.size).toBe(0)
    const again = await open(0)
    await again.close()
  })
})
