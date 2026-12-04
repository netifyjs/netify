import { describe, expect, test } from 'bun:test'

import { ByteBuf } from '../../../src/buffer/index.ts'
import {
  Channel,
  SimpleInboundHandler,
  type ChannelHandler,
  type HandlerContext,
  type OutboundHandler,
} from '../../../src/channel/index.ts'
import {
  AsyncFaultyHandler,
  EchoHandler,
  FaultyHandler,
  PrefixHandler,
  TextDecoderHandler,
  TextEncoderHandler,
  UpperHandler,
} from '../../fixtures/handlers/index.ts'
import { MemoryLogger } from '../../fixtures/logger/index.ts'
import { Recorder } from '../../fixtures/recorder/index.ts'
import { caught } from '../../fixtures/rejection/index.ts'
import { FakeTransport } from '../../fixtures/transport/index.ts'

/**
 * Channel on a fake socket, nothing in the pipeline yet
 * @param transport defaults to a fresh one
 * @param logger pass one in to check what got logged
 */
const createChannel = (
  transport: FakeTransport = new FakeTransport(),
  logger: MemoryLogger = new MemoryLogger(),
): Channel => new Channel(transport, { logger })

/**
 * Keeps strings for itself and lets everything else through
 * @class
 */
class StringCatcher extends SimpleInboundHandler<string> {
  /**
   * Strings it has caught so far
   */
  public readonly caught: string[]

  /**
   * Starts with nothing caught
   */
  public constructor() {
    super()

    this.caught = []
  }

  /**
   * Strings only
   * @param message whatever came in
   */
  protected accepts(message: unknown): message is string {
    return typeof message === 'string'
  }

  /**
   * Holds on to the string
   * @param context not needed here
   * @param message a string, thanks to accepts
   */
  protected messageReceived(context: HandlerContext, message: string): void {
    this.caught.push(message)
  }
}

describe('Pipeline', (): void => {
  test('adds, replaces and removes handlers', async (): Promise<void> => {
    const events: string[] = []
    const channel = createChannel()
    const first = new Recorder('b', events)

    channel.pipeline
      .addLast<Recorder>('b', first)
      .addFirst<Recorder>('a', new Recorder('a'))
      .addLast<Recorder>('d', new Recorder('d'))
      .addBefore<Recorder>('d', 'c', new Recorder('c'))
      .addAfter<Recorder>('d', 'e', new Recorder('e'))
    const old = channel.pipeline.context('b')
    const replacement = new Recorder('x', events)
    const replaced = channel.pipeline.replace<Recorder>('b', 'x', replacement)
    const names = channel.pipeline.names()
    await old?.fireChannelRead('late')
    channel.pipeline.remove<ChannelHandler>('x')

    expect<string[]>(names).toEqual(['a', 'x', 'c', 'd', 'e'])
    expect<ChannelHandler>(replaced).toBe(first)
    expect<string[]>(events).toEqual([
      'b:added',
      'x:added',
      'b:removed',
      'x:read',
      'x:removed',
    ])
    expect<unknown[]>(replacement.messages).toEqual(['late'])
    expect<() => void>((): void => {
      channel.pipeline.addLast<Recorder>('a', new Recorder('a'))
    }).toThrow('Handler name is taken')
  })

  test('passes inbound events from head to tail', async (): Promise<void> => {
    const events: string[] = []
    const channel = createChannel()
    const end = new Recorder('b', events)
    channel.pipeline
      .addLast<TextDecoderHandler>('decoder', new TextDecoderHandler())
      .addLast<Recorder>('a', new Recorder('a', events))
      .addLast<UpperHandler>('upper', new UpperHandler())
      .addLast<Recorder>('b', end)

    await channel.activate()
    await channel.pipeline.fireUserEventTriggered('ping')
    await channel.handleData(new TextEncoder().encode('hello'))

    expect<string[]>(events).toEqual([
      'a:added',
      'b:added',
      'a:active',
      'b:active',
      'a:event',
      'b:event',
      'a:read',
      'b:read',
      'a:complete',
      'b:complete',
    ])
    expect<unknown[]>(end.messages).toEqual(['HELLO'])
  })

  test('passes writes from tail to head', async (): Promise<void> => {
    const transport = new FakeTransport()
    const channel = createChannel(transport)
    channel.pipeline
      .addLast<TextEncoderHandler>('encoder', new TextEncoderHandler())
      .addLast<PrefixHandler>('outer', new PrefixHandler('<'))
      .addLast<TextDecoderHandler>('decoder', new TextDecoderHandler())
      .addLast<EchoHandler>('echo', new EchoHandler())
      .addLast<PrefixHandler>('inner', new PrefixHandler('!'))

    await channel.handleData(new TextEncoder().encode('ping'))
    await channel.writeAndFlush('hi')

    expect<string>(transport.text()).toBe('<ping<!hi')
  })

  test('routes read errors, reports failed writes and closes a reset connection', async (): Promise<void> => {
    const logger = new MemoryLogger()
    const unhandled = createChannel(new FakeTransport(), logger)
    unhandled.pipeline
      .addLast<FaultyHandler>('faulty', new FaultyHandler())
      .addLast<OutboundHandler>('broken', {
        /**
         * Throws before anything goes out
         */
        write: (): Promise<void> => {
          throw new Error('Write failed')
        },
      })
    const errors: unknown[] = []

    for (const faulty of [new FaultyHandler(), new AsyncFaultyHandler()]) {
      const recorder = new Recorder('end')
      const channel = createChannel()
      channel.pipeline
        .addLast<ChannelHandler>('faulty', faulty)
        .addLast<Recorder>('end', recorder)
      await channel.pipeline.fireChannelRead('message')
      await Bun.sleep(0)
      errors.push(...recorder.errors)
    }

    await unhandled.pipeline.fireChannelRead('message')
    const write = await caught(unhandled.write(ByteBuf.allocate()))

    expect<string>(write.message).toBe('Write failed')
    expect<unknown[]>(errors).toEqual([
      new Error('Read failed'),
      new Error('Async read failed'),
    ])
    const line = new FakeTransport()
    const dropped = createChannel(line, logger)
    const before = line.ended
    await dropped.pipeline.fireExceptionCaught(
      Object.assign(new Error('Read failed'), { code: 'ECONNRESET' }),
    )

    expect<boolean[]>([before, line.ended]).toEqual([false, true])
    expect<string[]>(
      logger.entries.map((entry): string => `${entry.level}:${entry.message}`),
    ).toEqual(['warn:Error was not handled', 'debug:Connection was reset'])

    const stalled = new FakeTransport(0)
    const writer = createChannel(stalled)
    const end = new Recorder('end')
    let sent = false
    writer.pipeline
      .addLast<OutboundHandler>('watcher', {
        /**
         * Notes the moment the bytes are really out
         * @param context where the write goes next
         * @param message what's being sent
         */
        write: (context: HandlerContext, message: unknown): Promise<void> =>
          context.write(message).then((): void => {
            sent = true
          }),
      })
      .addLast<Recorder>('end', end)
    await writer.activate()

    writer.writeAndFlushSync(Uint8Array.of(1, 2))
    await Bun.sleep(0)
    const early = sent
    stalled.budget = 2
    writer.handleDrain()
    await Bun.sleep(0)
    writer.writeAndFlushSync('text')
    await Bun.sleep(0)

    expect<boolean[]>([early, sent]).toEqual([false, true])
    expect<unknown[]>(end.errors).toEqual([
      new TypeError('Message type is not supported'),
    ])
  })

  test('hands typed messages to a simple handler', async (): Promise<void> => {
    const channel = createChannel()
    const catcher = new StringCatcher()
    const recorder = new Recorder('end')
    channel.pipeline
      .addLast<StringCatcher>('catcher', catcher)
      .addLast<Recorder>('end', recorder)
      .addLast<ChannelHandler>('loose', {
        /**
         * Returns a number like untyped code might
         */
        channelRead: (): number => 1,
      } as unknown as ChannelHandler)

    await channel.pipeline.fireChannelRead('hello')
    await channel.pipeline.fireChannelRead(42)

    expect<string[]>(catcher.caught).toEqual(['hello'])
    expect<unknown[]>(recorder.messages).toEqual([42])
    expect<unknown[]>(recorder.errors).toEqual([])
    expect<StringCatcher | null>(channel.pipeline.find(StringCatcher)).toBe(
      catcher,
    )
  })
})
