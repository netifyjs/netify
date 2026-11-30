import { describe, expect, test } from 'bun:test'

import { ByteBuf } from '../../../src/buffer/index.ts'
import { LoggingHandler } from '../../../src/handler/index.ts'
import type { LogFields } from '../../../src/logger/index.ts'
import { Harness } from '../../fixtures/harness/index.ts'
import { type LogEntry, MemoryLogger } from '../../fixtures/logger/index.ts'

describe('LoggingHandler', (): void => {
  test('logs events and passes them on, odd objects too', async (): Promise<void> => {
    const logger = new MemoryLogger()
    const harness = new Harness(new LoggingHandler(logger))

    await harness.feed('hello')
    await harness.channel.writeAndFlush(ByteBuf.fromString('reply'))
    await harness.channel.pipeline.fireUserEventTriggered('tick')
    await harness.channel.pipeline.fireExceptionCaught(new Error('Broken'))
    await harness.channel.close()

    expect<string[]>(
      logger.entries.map((entry: LogEntry): string => entry.message),
    ).toEqual([
      'Channel became active',
      'Message was read',
      'Read batch completed',
      'Message was written',
      'Channel was flushed',
      'User event fired',
      'Error was caught',
      'Channel is closing',
      'Channel became inactive',
    ])
    expect<LogFields | undefined>(logger.entries[1]?.fields).toEqual({
      channel: harness.channel.id,
      message: 'ByteBuf(5)',
    })
    expect<string[]>(harness.texts()).toEqual(['hello'])
    expect<string[]>(harness.errors()).toEqual(['Broken'])
    expect<string>(harness.transport.text()).toBe('reply')

    const quiet = new MemoryLogger()
    const odds = new Harness(new LoggingHandler(quiet))
    const odd: unknown = JSON.parse('{"constructor":null}')
    const bare: unknown = Object.create(null)
    await odds.ready

    await odds.channel.pipeline.fireChannelRead(odd)
    await odds.channel.pipeline.fireChannelRead(bare)

    expect<unknown[]>(odds.recorder.messages).toEqual([odd, bare])
    expect<string[]>(odds.errors()).toEqual([])
    expect<unknown[]>(
      quiet.entries
        .slice(1)
        .map((entry: LogEntry): unknown => entry.fields['message']),
    ).toEqual(['Object', 'Object'])
  })
})
