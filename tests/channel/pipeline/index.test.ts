import { describe, expect, test } from 'bun:test'

import {
  Channel,
  SimpleInboundHandler,
  type ChannelHandler,
  type HandlerContext,
  type OutboundHandler,
} from '../../../src/channel/index.ts'
import { DecoderError } from '../../../src/codec/index.ts'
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
  test('adds, replaces and removes handlers', (): void => {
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
    const replaced = channel.pipeline.replace('b', 'x', replacement)
    const names = channel.pipeline.names()
    old?.fireChannelRead('late')
    channel.pipeline.remove('x')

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
    expect<ChannelHandler | null>(channel.pipeline.get('x')).toBeNull()
    expect<() => void>((): void => {
      channel.pipeline.addLast<Recorder>('a', new Recorder('a'))
    }).toThrow('Handler name is taken')
  })

  test('passes inbound events from head to tail', (): void => {
    const events: string[] = []
    const channel = createChannel()
    const end = new Recorder('b', events)
    channel.pipeline
      .addLast<TextDecoderHandler>('decoder', new TextDecoderHandler())
      .addLast<Recorder>('a', new Recorder('a', events))
      .addLast<UpperHandler>('upper', new UpperHandler())
      .addLast<Recorder>('b', end)

    channel.activate()
    channel.pipeline.fireUserEventTriggered('ping')
    channel.receiveBytes(new TextEncoder().encode('hello'))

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

    channel.receiveBytes(new TextEncoder().encode('ping'))
    channel.writeAndFlush('hi')
    await channel.flushed()

    expect<string>(transport.text()).toBe('<ping<!hi')
  })

  test('routes read and write errors and closes a reset or garbled connection', async (): Promise<void> => {
    const errors: unknown[] = []
    for (const faulty of [new FaultyHandler(), new AsyncFaultyHandler()]) {
      const recorder = new Recorder('end')
      const channel = createChannel()
      channel.pipeline
        .addLast<ChannelHandler>('faulty', faulty)
        .addLast<Recorder>('end', recorder)
      channel.pipeline.fireChannelRead('message')
      await Bun.sleep(0)
      errors.push(...recorder.errors)
    }

    const stalled = new FakeTransport(0)
    const writer = createChannel(stalled)
    const end = new Recorder('end')
    writer.pipeline
      .addLast<OutboundHandler>('broken', {
        /**
         * Throws on text and lets bytes through
         * @param context where the write goes next
         * @param message what's being sent
         */
        write: (context: HandlerContext, message: unknown): void => {
          if (message === 'boom') throw new Error('Write failed')
          context.write(message)
        },
      })
      .addLast<Recorder>('end', end)
    writer.activate()

    let sent = false
    writer.writeAndFlush(Uint8Array.of(1, 2))
    const flushed = writer.flushed().then((): void => {
      sent = true
    })
    await Bun.sleep(0)
    const early = sent
    stalled.budget = 2
    writer.drained()
    await flushed
    writer.write('boom')
    writer.writeAndFlush('text')

    expect<unknown[]>(errors).toEqual([
      new Error('Read failed'),
      new Error('Async read failed'),
    ])
    expect<boolean[]>([early, sent]).toEqual([false, true])
    expect<unknown[]>(end.errors).toEqual([
      new Error('Write failed'),
      new TypeError('Message type is not supported'),
    ])

    const logger = new MemoryLogger()
    const line = new FakeTransport()
    const dropped = createChannel(line, logger)
    dropped.pipeline.fireExceptionCaught(new Error('Lost'))
    dropped.pipeline.fireExceptionCaught(
      Object.assign(new Error('Read failed'), { code: 'ECONNRESET' }),
    )
    await dropped.closed

    const garbledLogger = new MemoryLogger()
    const garbledLine = new FakeTransport()
    const garbled = createChannel(garbledLine, garbledLogger)
    garbled.pipeline.fireExceptionCaught(new DecoderError('Frame is too large'))
    garbled.pipeline.fireExceptionCaught(new DecoderError('Frame is too large'))
    await garbled.closed

    expect<boolean[]>([line.ended, garbledLine.ended]).toEqual([true, true])
    expect<string[]>(
      [...logger.entries, ...garbledLogger.entries].map(
        (entry): string => `${entry.level}:${entry.message}`,
      ),
    ).toEqual([
      'warn:Error was not handled',
      'debug:Connection was reset',
      'debug:Inbound bytes were not decoded',
    ])
  })

  test('hands typed messages to a simple handler', (): void => {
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

    channel.pipeline.fireChannelRead('hello')
    channel.pipeline.fireChannelRead(42)

    expect<string[]>(catcher.caught).toEqual(['hello'])
    expect<unknown[]>(recorder.messages).toEqual([42])
    expect<unknown[]>(recorder.errors).toEqual([])
    expect<StringCatcher | null>(
      channel.pipeline.find<StringCatcher>(StringCatcher),
    ).toBe(catcher)
  })

  test('refreshes eager links when handlers are removed mid read or mid write', async (): Promise<void> => {
    const transport = new FakeTransport()
    const channel = createChannel(transport)
    const seen: string[] = []

    channel.pipeline
      .addLast<ChannelHandler>('encoder', {
        /**
         * Removes itself during write and forwards bytes directly
         * @param context pipeline slot
         * @param message outbound bytes
         */
        write: (context: HandlerContext, message: unknown): void => {
          context.pipeline.remove('encoder')
          context.write(message)
        },
      })
      .addLast<ChannelHandler>('remover', {
        /**
         * Removes the next handler before forwarding
         * @param context pipeline slot
         * @param message inbound value
         */
        channelRead: (context: HandlerContext, message: unknown): void => {
          if (context.pipeline.get('skipped') !== null) {
            context.pipeline.remove('skipped')
          }

          context.fireChannelRead(message)
        },
      })
      .addLast<ChannelHandler>('skipped', {
        /**
         * Should never run once removed ahead of it
         * @param context pipeline slot
         * @param message inbound value
         */
        channelRead: (context: HandlerContext, message: unknown): void => {
          seen.push(`skipped:${String(message)}`)
          context.fireChannelRead(message)
        },
      })
      .addLast<ChannelHandler>('sink', {
        /**
         * Records inbound strings and echoes a byte
         * @param context pipeline slot
         * @param message inbound value
         */
        channelRead: (context: HandlerContext, message: unknown): void => {
          seen.push(`sink:${String(message)}`)
          context.writeAndFlush(Uint8Array.of(65))
        },
      })

    channel.pipeline.fireChannelRead('first')
    channel.pipeline.fireChannelRead('second')
    await channel.flushed()

    expect<string[]>(seen).toEqual(['sink:first', 'sink:second'])
    expect<boolean>(channel.pipeline.writesToSocket).toBe(true)
    expect<number[]>(transport.written()).toEqual([65, 65])
  })
})
