import { describe, expect, test } from 'bun:test'

import { ByteBuf } from '../../../src/buffer/index.ts'
import type { HandlerContext } from '../../../src/channel/index.ts'
import {
  BinaryCodec,
  MessageToMessageDecoder,
  MessageToMessageEncoder,
  StringEncoder,
} from '../../../src/codec/index.ts'
import { EncoderError } from '../../../src/error/index.ts'
import { Harness } from '../../fixtures/harness/index.ts'

/**
 * Splits a string on spaces
 * @class
 */
class WordDecoder extends MessageToMessageDecoder<string> {
  /**
   * Only strings
   * @param message whatever came in
   */
  protected accepts(message: unknown): message is string {
    return typeof message === 'string'
  }

  /**
   * One output per word, throws on bad
   * @param context unused
   * @param message the sentence
   * @param out words go here
   */
  protected decode(
    context: HandlerContext,
    message: string,
    out: unknown[],
  ): void {
    if (message === 'bad') throw new TypeError('Bad word')

    out.push(...message.split(' '))
  }
}

/**
 * Writes numbers as bytes and drops zeroes
 * @class
 */
class NumberEncoder extends MessageToMessageEncoder<number> {
  /**
   * Only numbers
   * @param message outgoing message
   */
  protected accepts(message: unknown): message is number {
    return typeof message === 'number'
  }

  /**
   * One byte, or the same byte twice above nine
   * @param context unused
   * @param message number to write
   * @param out buffers go here
   */
  protected encode(
    context: HandlerContext,
    message: number,
    out: unknown[],
  ): void {
    if (message === 0) return

    out.push(ByteBuf.allocate(1).writeUint8(message))
    if (message > 9) out.push(ByteBuf.allocate(1).writeUint8(message))
  }
}

describe('MessageToMessageDecoder', (): void => {
  test('turns one message into many', (): void => {
    const harness = new Harness(new WordDecoder())

    harness.channel.pipeline.fireChannelRead('one two')
    harness.channel.pipeline.fireChannelRead(7)
    harness.channel.pipeline.fireChannelRead('bad')

    expect<unknown[]>(harness.recorder.messages).toEqual(['one', 'two', 7])
    expect<string[]>(harness.errors()).toEqual(['Decoding failed'])
  })
})

describe('MessageToMessageEncoder', (): void => {
  test('writes every encoded message and reports failures', async (): Promise<void> => {
    const numbers = new Harness(new NumberEncoder())
    const texts = new Harness(new StringEncoder())
    const picky = new Harness(
      new BinaryCodec<string>({
        /**
         * Falls over on purpose
         */
        encode: (): Uint8Array => {
          throw new TypeError('Picky')
        },
        /**
         * Never used
         */
        decode: (): string => '',
        /**
         * Only strings
         * @param message outgoing message
         */
        accepts: (message: unknown): message is string =>
          typeof message === 'string',
      }),
    )

    for (const message of [5, 12, Uint8Array.of(1), 0]) {
      numbers.channel.writeAndFlush(message)
    }

    texts.channel.writeAndFlush('café')
    picky.channel.writeAndFlush('no')
    await Promise.all([numbers.channel.flushed(), texts.channel.flushed()])

    expect<number[]>(numbers.transport.written()).toEqual([5, 12, 12, 1])
    expect<string[]>(numbers.errors()).toEqual(['Encoder wrote nothing'])
    expect<boolean>(numbers.recorder.errors[0] instanceof EncoderError).toBe(
      true,
    )
    expect<string>(texts.transport.text()).toBe('café')
    expect<string[]>(picky.errors()).toEqual(['Encoding failed'])
    expect<boolean>(picky.recorder.errors[0] instanceof EncoderError).toBe(true)
  })
})
