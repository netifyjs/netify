import { afterEach, describe, expect, test } from 'bun:test'

import { type ShardLink, ShardSlots, SlotTable } from '../../../../src/index.ts'
import { type LogEntry, MemoryLogger } from '../../../fixtures/logger/index.ts'
import { KeyMover } from '../../../fixtures/mover/index.ts'
import { LocalShards } from '../../../fixtures/shards/index.ts'

let shards: LocalShards | null = null
const open: ShardSlots[] = []

afterEach(async (): Promise<void> => {
  for (const slots of open.splice(0)) slots.close()
  await shards?.close()
  shards = null
})

/**
 * Opens slots on a link
 * @param link the link
 * @param mover what lives in the slots
 * @param logger where they log
 */
const start = (
  link: ShardLink,
  mover: KeyMover,
  logger = new MemoryLogger(),
): ShardSlots => {
  const slots = ShardSlots.of({
    link,
    name: 'zones',
    mover,
    balance: false,
    logger,
  })
  open.push(slots)
  return slots
}

describe('SlotTransfer', (): void => {
  test('waits longer each time a slot is turned down and logs it once', async (): Promise<void> => {
    shards = new LocalShards(2)
    const [first, second] = await shards.openAll()
    if (!first || !second) throw new Error('Shards are missing')

    const refusing = new KeyMover()
    const leaving = new KeyMover()
    const logger = new MemoryLogger()
    const staying = start(first, refusing, logger)
    const slots = start(second, leaving)
    await LocalShards.until(
      (): boolean => staying.stats.held + slots.stats.held === SlotTable.size,
    )

    refusing.refusing = true
    await slots.drain(1500)

    const refused = logger.entries.filter(
      (entry: LogEntry): boolean => entry.message === 'Slot was turned down',
    )
    expect<number>(leaving.packs.size).toBeGreaterThan(256)
    expect<number>(Math.max(...leaving.packs.values())).toBeLessThan(5)
    expect<number>(refused.length).toBe(leaving.packs.size)
  })
})
