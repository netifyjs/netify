import { describe, expect, test } from 'bun:test'

import {
  ContinuationWebSocketFrame,
  CorruptedFrameError,
  PingWebSocketFrame,
  TextWebSocketFrame,
  WebSocketFrame,
  WebSocketFrameDecoder,
  WebSocketFrameEncoder,
} from '../../../../src/codec/websocket/index.ts'
import { Harness } from '../../../fixtures/harness/index.ts'

/**
 * Masks a short payload the way a client would send it
 * @param first FIN bit and opcode
 * @param payload bytes before masking
 */
const masked = (first: number, payload: readonly number[]): number[] => {
  const key = [1, 2, 3, 4]

  const body = WebSocketFrameEncoder.mask(
    Uint8Array.from(payload),
    Uint8Array.from(key),
  )
  return [first, 0x80 | payload.length, ...key, ...body]
}

/**
 * Decoder that wants masked frames, like a server
 * @param maxFramePayloadLength payload size it'll refuse above
 * @param inPlace whether frames are slices of the read buffer
 */
const serverHarness = (
  maxFramePayloadLength = 1024,
  inPlace = false,
): Harness =>
  new Harness(
    new WebSocketFrameDecoder({
      expectMaskedFrames: true,
      maxFramePayloadLength,
      inPlace,
    }),
  )

/**
 * Summary of each decoded frame
 * @param harness what decoded them
 */
const framesOf = (harness: Harness): string[] =>
  harness.recorder.messages.map((frame: unknown): string =>
    frame instanceof WebSocketFrame
      ? `${frame.constructor.name} ${String(frame.finalFragment)} ${frame.content.toUint8Array().join(',')}`
      : 'other',
  )

describe('WebSocketFrameDecoder', (): void => {
  test('decodes fragments byte by byte and checks their text', async (): Promise<void> => {
    const harness = serverHarness()
    const bytes = [
      ...masked(0x01, [0x61]),
      ...masked(0x89, []),
      ...masked(0x80, [0x62]),
    ]

    await harness.feed(...bytes.map((byte: number): number[] => [byte]))

    const kinds = harness.recorder.messages.map((message: unknown): string => {
      if (message instanceof TextWebSocketFrame)
        return `text:${String(message.finalFragment)}`
      if (message instanceof PingWebSocketFrame) return 'ping'
      if (message instanceof ContinuationWebSocketFrame)
        return `more:${message.text()}`
      return 'other'
    })
    expect<string[]>(kinds).toEqual(['text:false', 'ping', 'more:b'])

    const closing = serverHarness()
    const broken = serverHarness()

    await closing.feed(masked(0x01, [0xc3]), masked(0x80, [0xa9]), [
      ...masked(0x88, [0x03, 0xe8]),
      ...masked(0x81, [0x61]),
    ])
    await broken.feed(masked(0x01, [0xc3]), masked(0x80, [0x28]))

    expect<string[]>(closing.errors()).toEqual([])
    expect<string[]>(broken.errors()).toEqual(['Text is invalid'])
    expect<string[]>(
      closing.recorder.messages.map((frame: unknown): string =>
        frame instanceof WebSocketFrame ? frame.constructor.name : 'other',
      ),
    ).toEqual([
      'TextWebSocketFrame',
      'ContinuationWebSocketFrame',
      'CloseWebSocketFrame',
    ])
  })

  test('refuses bad frames with a close status', async (): Promise<void> => {
    const cases: [Harness, number[], string, number][] = [
      [
        serverHarness(),
        masked(0x88, [0x03, 0xe8, 0xff]),
        'Close reason is invalid',
        1007,
      ],
      [serverHarness(125), [0x82, 0xfe, 0, 126], 'Frame is too large', 1009],
      [
        serverHarness(),
        [0x82, 0xfe, 0, 5, 0, 0, 0, 0, 1, 2, 3, 4, 5],
        'Frame length is not minimal',
        1002,
      ],
      [
        serverHarness(),
        [0x82, 0xff, 0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
        'Frame length is invalid',
        1002,
      ],
      [serverHarness(), masked(0x81, [0xff]), 'Text is invalid', 1007],
    ]

    for (const [harness, bytes, message, status] of cases) {
      await harness.feed(bytes, masked(0x81, [0x61]))

      const failure = harness.recorder.errors[0]
      if (!(failure instanceof CorruptedFrameError))
        throw new Error('Not corrupt')
      expect<string[]>(harness.errors()).toEqual([message])
      expect<number>(failure.status).toBe(status)
      expect<unknown[]>(harness.recorder.messages).toEqual([])
    }
  })

  test('decodes the same frames in place', async (): Promise<void> => {
    const bytes = [
      ...masked(0x81, [0x68, 0xc3, 0xa9]),
      ...masked(0x01, [0xc3]),
      ...masked(0x89, [0x70]),
      ...masked(0x80, [0xa9, 0x21]),
      ...masked(0x82, []),
      ...masked(0x88, [0x03, 0xe8]),
    ]
    const whole = serverHarness()
    await whole.feed(bytes)
    const expected = framesOf(whole)

    for (let split = 1; split < bytes.length; split++) {
      const harness = serverHarness(1024, true)
      await harness.feed(bytes.slice(0, split), bytes.slice(split))

      expect<string[]>(framesOf(harness)).toEqual(expected)
      expect<string[]>(harness.errors()).toEqual([])
    }

    expect<number>(expected.length).toBe(6)
  })

  test('keeps a held frame intact in place', async (): Promise<void> => {
    const harness = new Harness(
      new WebSocketFrameDecoder({ expectMaskedFrames: true }),
    )
    const first = masked(0x82, [1, 2, 3])
    const later = masked(0x82, Array.from<number>({ length: 100 }).fill(9))

    await harness.feed([...first, ...later.slice(0, 20)], later.slice(20, 60), [
      ...later.slice(60),
      ...masked(0x82, [4, 5, 6]),
    ])

    const held = harness.recorder.messages[0]
    if (!(held instanceof WebSocketFrame)) throw new Error('Not a frame')
    expect<number[]>([...held.content.toUint8Array()]).toEqual([1, 2, 3])
    expect<number>(held.content.maxCapacity).toBe(3)
    expect<string | undefined>(framesOf(harness)[2]).toBe(
      'BinaryWebSocketFrame true 4,5,6',
    )
    expect<number>(harness.recorder.messages.length).toBe(3)
  })

  test('unmasks large payloads cleanly across every byte alignment', async (): Promise<void> => {
    const key = Uint8Array.of(0x13, 0x57, 0x9b, 0xdf)
    const lengths = [31, 32, 33, 34, 35, 36, 259]

    for (const inPlace of [true, false]) {
      for (const length of lengths) {
        const plain = new Uint8Array(length).map(
          (_: number, index: number): number => (index * 37 + 11) & 0xff,
        )
        const body = WebSocketFrameEncoder.mask(plain.slice(), key)
        const head =
          length < 126
            ? [0x82, 0x80 | length, ...key]
            : [0x82, 0xfe, length >>> 8, length & 0xff, ...key]

        for (let shift = 0; shift < 4; shift++) {
          const harness = serverHarness(4096, inPlace)
          const pad = masked(0x82, new Array<number>(shift).fill(0xaa))
          const frame = Uint8Array.from([...pad, ...head, ...body])

          await harness.feed(frame)

          const decoded = harness.recorder.messages[1]
          if (!(decoded instanceof WebSocketFrame)) {
            throw new Error('Not a frame')
          }
          expect<Uint8Array>(decoded.content.toUint8Array()).toEqual(plain)
        }
      }
    }
  })

  test('enforces maxMessagePayloadLength across fragmented continuations', async (): Promise<void> => {
    const harness = new Harness(
      new WebSocketFrameDecoder({
        /**
         * Server-side masked frames
         */
        expectMaskedFrames: true,
        /**
         * Single frame limit
         */
        maxFramePayloadLength: 125,
        /**
         * Cumulative fragmented message limit
         */
        maxMessagePayloadLength: 6,
      }),
    )

    await harness.feed(
      masked(0x02, [1, 2, 3]),
      masked(0x89, [9, 9, 9, 9]),
      masked(0x80, [4, 5, 6]),
    )
    expect<string[]>(harness.errors()).toEqual([])
    expect<number>(harness.recorder.messages.length).toBe(3)

    await harness.feed(masked(0x02, [1, 2, 3, 4]), masked(0x80, [5, 6, 7]))
    const failure = harness.recorder.errors[0]
    if (!(failure instanceof CorruptedFrameError)) {
      throw new Error('Not corrupt')
    }

    expect<string[]>(harness.errors()).toEqual(['Message is too large'])
    expect<number>(failure.status).toBe(1009)
  })

  test('enforces maxFragments across zero-byte continuations', async (): Promise<void> => {
    expect<() => WebSocketFrameDecoder>(
      (): WebSocketFrameDecoder =>
        new WebSocketFrameDecoder({
          /**
           * Server-side masked frames
           */
          expectMaskedFrames: true,
          /**
           * Negative fragment cap
           */
          maxFragments: -1,
        }),
    ).toThrow(new RangeError('Max fragments is invalid'))

    const harness = new Harness(
      new WebSocketFrameDecoder({
        /**
         * Server-side masked frames
         */
        expectMaskedFrames: true,
        /**
         * Small fragment cap
         */
        maxFragments: 3,
      }),
    )

    await harness.feed(
      masked(0x02, []),
      masked(0x89, []),
      masked(0x00, []),
      masked(0x80, []),
    )
    expect<string[]>(harness.errors()).toEqual([])
    expect<number>(harness.recorder.messages.length).toBe(4)

    await harness.feed(
      masked(0x02, []),
      masked(0x00, []),
      masked(0x00, []),
      masked(0x80, []),
    )
    const failure = harness.recorder.errors[0]
    if (!(failure instanceof CorruptedFrameError)) {
      throw new Error('Not corrupt')
    }

    expect<string[]>(harness.errors()).toEqual(['Too many fragments'])
    expect<number>(failure.status).toBe(1009)

    const unlimited = new Harness(
      new WebSocketFrameDecoder({
        /**
         * Server-side masked frames
         */
        expectMaskedFrames: true,
        /**
         * Unlimited fragments
         */
        maxFragments: 0,
      }),
    )
    await unlimited.feed(
      masked(0x02, []),
      masked(0x00, []),
      masked(0x00, []),
      masked(0x00, []),
      masked(0x80, []),
    )
    expect<string[]>(unlimited.errors()).toEqual([])
    expect<number>(unlimited.recorder.messages.length).toBe(5)
  })

  test('gives each unmasked frame its own backing buffer and copying slice', async (): Promise<void> => {
    const harness = serverHarness(1024, false)
    await harness.feed(masked(0x82, [1, 2, 3, 4]), masked(0x82, [5, 6, 7, 8]))

    const first = harness.recorder.messages[0]
    const second = harness.recorder.messages[1]
    if (
      !(first instanceof WebSocketFrame) ||
      !(second instanceof WebSocketFrame)
    ) {
      throw new Error('Missing decoded frames')
    }

    const firstBytes = first.content.array
    const secondBytes = second.content.array
    expect<boolean>(firstBytes.buffer === secondBytes.buffer).toBe(false)
    expect<number>(firstBytes.byteOffset).toBe(0)
    expect<number>(firstBytes.buffer.byteLength).toBe(firstBytes.byteLength)
    expect<number>(secondBytes.byteOffset).toBe(0)
    expect<number>(secondBytes.buffer.byteLength).toBe(secondBytes.byteLength)

    const copy = firstBytes.slice()
    copy[0] = 99
    expect<number | undefined>(firstBytes[0]).toBe(1)
  })
})
