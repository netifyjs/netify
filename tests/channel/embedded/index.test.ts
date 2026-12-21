import { expect, test } from 'bun:test'

import {
  ByteBuf,
  DecoderError,
  EmbeddedChannel,
  InboundHandlerAdapter,
  LengthFieldBasedFrameDecoder,
  LineBasedFrameDecoder,
  StringDecoder,
  StringEncoder,
  type HandlerContext,
} from '../../../src/index.ts'

/**
 * Shouts every line back
 * @class
 */
class Shout extends InboundHandlerAdapter {
  /**
   * Answers one line
   * @param context the channel
   * @param message the line
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    if (message === 'boom') throw new Error('Line is cursed')

    context.writeAndFlush(`${String(message).toUpperCase()}\n`)
    context.fireChannelRead(message)
  }
}

/**
 * A line server with nothing but the handlers
 */
const server = (): EmbeddedChannel =>
  EmbeddedChannel.of(
    new LineBasedFrameDecoder({ maxLength: 16 }),
    new StringDecoder(),
    new StringEncoder(),
    new Shout(),
  )

test('runs lines in and replies out with no socket', async (): Promise<void> => {
  const channel = server()
  const text = new TextEncoder()

  expect<boolean>(channel.writeInbound(text.encode('hi\nyo'))).toBe(true)
  expect<string | null>(channel.readInbound<string>()).toBe('hi')
  expect<string | null>(channel.readInbound<string>()).toBe(null)

  channel.writeInbound(ByteBuf.wrap(text.encode('u\n')))
  expect<string | null>(channel.readInbound<string>()).toBe('you')
  expect<string[]>(
    [
      channel.readOutbound(),
      channel.readOutbound(),
      channel.readOutbound(),
    ].map((bytes: Uint8Array | null): string =>
      bytes === null ? 'none' : new TextDecoder().decode(bytes),
    ),
  ).toEqual(['HI\n', 'YOU\n', 'none'])

  channel.writeOutbound('raw\n')
  expect<boolean>(await channel.done()).toBe(true)
  expect<boolean>(channel.isActive).toBe(false)
})

test('throws what handlers threw and closes on bad input like a socket would', (): void => {
  const cursed = server()
  expect<() => void>((): void => {
    cursed.writeInbound(new TextEncoder().encode('boom\n'))
  }).toThrow('Line is cursed')
  expect<boolean>(cursed.isActive).toBe(true)

  const flooded = server()
  expect<() => void>((): void => {
    flooded.writeInbound(new Uint8Array(40).fill(0x61))
  }).toThrow(DecoderError)
  expect<boolean>(flooded.isActive).toBe(false)
})

test('keeps pooled frames intact after the decoder lets them go', (): void => {
  const channel = EmbeddedChannel.of(
    new LengthFieldBasedFrameDecoder({
      maxFrameLength: 8,
      lengthFieldLength: 1,
      initialBytesToStrip: 1,
    }),
  )

  for (const byte of [2, 1, 2, 2, 3, 4]) {
    channel.writeInbound(Uint8Array.of(byte))
  }

  const frames = [
    channel.readInbound<ByteBuf>(),
    channel.readInbound<ByteBuf>(),
  ].map((frame: ByteBuf | null): number[] => [...(frame?.toUint8Array() ?? [])])
  expect<number[][]>(frames).toEqual([
    [1, 2],
    [3, 4],
  ])
})
