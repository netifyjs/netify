import { describe, expect, spyOn, test } from 'bun:test'

import { ByteBuf } from '../../../src/buffer/index.ts'
import {
  DelimiterBasedFrameDecoder,
  FixedLengthFrameDecoder,
  LineBasedFrameDecoder,
} from '../../../src/codec/index.ts'
import { Harness } from '../../fixtures/harness/index.ts'

describe('FixedLengthFrameDecoder', (): void => {
  test('splits bytes into equal frames in one pass', async (): Promise<void> => {
    const harness = new Harness(new FixedLengthFrameDecoder(3))
    const filler = Array<string>(50).fill('hijklmnopqrs')

    await harness.feed('ab', 'cde', 'fg', ...filler)

    const batched = new FixedLengthFrameDecoder(3)
    const decodeSpy = spyOn(
      batched as unknown as { decode: (...args: unknown[]) => void },
      'decode',
    )
    const batchHarness = new Harness(batched)
    await batchHarness.feed('abcdefghijkl')

    expect<string[]>(harness.texts().slice(0, 3)).toEqual(['abc', 'def', 'ghi'])
    expect<number>(harness.texts().length).toBe(202)
    expect<string[]>(batchHarness.texts()).toEqual(['abc', 'def', 'ghi', 'jkl'])
    expect<number>(decodeSpy.mock.calls.length).toBe(1)
  })
})

describe('DelimiterBasedFrameDecoder', (): void => {
  test('splits at delimiters across reads and refuses big frames', async (): Promise<void> => {
    const harness = new Harness(
      new DelimiterBasedFrameDecoder({
        maxFrameLength: 16,
        delimiters: [Uint8Array.of(0), Uint8Array.of(44)],
      }),
    )
    const small = new Harness(
      new DelimiterBasedFrameDecoder({
        maxFrameLength: 4,
        delimiters: DelimiterBasedFrameDecoder.nulDelimiter,
      }),
    )

    await harness.feed('one\0tw', 'o\0\0th,ree')
    await small.feed('ok\0toolong', 'stillgoing\0fine\0')

    expect<string[]>(harness.texts()).toEqual(['one', 'two', '', 'th'])
    expect<string[]>(small.texts()).toEqual(['ok'])
    expect<string[]>(small.errors()).toEqual(['Frame is too large'])
    expect<boolean>(small.channel.isActive).toBe(false)

    /**
     * A CRLF decoder with a four byte cap
     */
    const build = (): Harness =>
      new Harness(
        new DelimiterBasedFrameDecoder({
          maxFrameLength: 4,
          delimiters: [Uint8Array.of(13, 10)],
        }),
      )
    const full = build()
    const long = build()

    await full.feed('abcd\r', '\nok\r\n')
    await long.feed(...'toolong\r\nok\r\n'.split(''))

    expect<string[]>(full.texts()).toEqual(['abcd', 'ok'])
    expect<string[]>(full.errors()).toEqual([])
    expect<string[]>(long.texts()).toEqual([])
    expect<string[]>(long.errors()).toEqual(['Frame is too large'])
  })

  test('searches only the new bytes of a frame in pieces', async (): Promise<void> => {
    const harness = new Harness(
      new DelimiterBasedFrameDecoder({
        maxFrameLength: 4096,
        delimiters: [Uint8Array.of(13, 10)],
      }),
    )
    const search = spyOn(ByteBuf.prototype, 'indexOf')

    for (let index = 0; index < 1000; index++) await harness.feed('a')
    const starts = search.mock.calls.map(
      (call: Parameters<ByteBuf['indexOf']>): number => call[1] ?? 0,
    )
    search.mockRestore()
    await harness.feed('\r\n')

    expect<number>(starts.at(-1) ?? 0).toBeGreaterThanOrEqual(990)
    expect<number>(harness.texts()[0]?.length ?? 0).toBe(1000)
  })
})

describe('LineBasedFrameDecoder', (): void => {
  test('refuses delimiters that overlap', (): void => {
    const build = (): DelimiterBasedFrameDecoder =>
      new DelimiterBasedFrameDecoder({
        maxFrameLength: 16,
        delimiters: [new TextEncoder().encode('abc'), Uint8Array.of(98)],
      })

    expect<() => DelimiterBasedFrameDecoder>(build).toThrow(
      'Delimiters overlap',
    )
  })

  test('splits at CRLF and LF', async (): Promise<void> => {
    const harness = new Harness(new LineBasedFrameDecoder({ maxLength: 16 }))

    await harness.feed('first\r\nsec', 'ond\nthird\r', '\n')

    expect<string[]>(harness.texts()).toEqual(['first', 'second', 'third'])
  })
})
