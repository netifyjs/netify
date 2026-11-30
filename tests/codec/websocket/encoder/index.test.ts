import { describe, expect, test } from 'bun:test'

import {
  BinaryWebSocketFrame,
  CloseWebSocketFrame,
  TextWebSocketFrame,
  WebSocketCloseStatus,
  WebSocketFrame,
  WebSocketFrameDecoder,
  WebSocketFrameEncoder,
} from '../../../../src/codec/websocket/index.ts'
import { Harness } from '../../../fixtures/harness/index.ts'

describe('WebSocketFrameEncoder', (): void => {
  test('encodes frames of each length', async (): Promise<void> => {
    const harness = new Harness(
      new WebSocketFrameEncoder({ maskPayload: false }),
    )
    const decoder = new Harness(
      new WebSocketFrameDecoder({
        expectMaskedFrames: false,
        maxFramePayloadLength: 70000,
      }),
    )

    await harness.channel.writeAndFlush(new TextWebSocketFrame('hi'))
    await harness.channel.writeAndFlush(
      new BinaryWebSocketFrame(new Uint8Array(200)),
    )
    await harness.channel.writeAndFlush(
      new BinaryWebSocketFrame(new Uint8Array(70000), false),
    )
    await harness.channel.writeAndFlush(
      new CloseWebSocketFrame(WebSocketCloseStatus.GOING_AWAY.code, 'bye'),
    )

    await decoder.feed(Uint8Array.from(harness.transport.written()))

    const bytes = harness.transport.written()
    const sizes = decoder.recorder.messages.map((frame: unknown): number =>
      frame instanceof WebSocketFrame ? frame.content.readableBytes : -1,
    )
    expect<number[]>(bytes.slice(0, 4)).toEqual([0x81, 2, 0x68, 0x69])
    expect<number[]>(bytes.slice(4, 8)).toEqual([0x82, 126, 0, 200])
    expect<number[]>(bytes.slice(208, 218)).toEqual([
      0x02, 127, 0, 0, 0, 0, 0, 0x01, 0x11, 0x70,
    ])
    expect<number[]>(bytes.slice(-7)).toEqual([
      0x88, 5, 0x03, 0xe9, 0x62, 0x79, 0x65,
    ])
    expect<number[]>(sizes).toEqual([2, 200, 70000, 5])
  })

  test('stages sync writes like awaited ones and masks them', async (): Promise<void> => {
    const awaited = new Harness(
      new WebSocketFrameEncoder({ maskPayload: false }),
    )
    const staged = new Harness(
      new WebSocketFrameEncoder({ maskPayload: false }),
    )
    const client = new Harness(new WebSocketFrameEncoder({ maskPayload: true }))
    const server = new Harness(
      new WebSocketFrameDecoder({
        expectMaskedFrames: true,
        maxFramePayloadLength: 70000,
      }),
    )
    const frames = (): WebSocketFrame[] => [
      new TextWebSocketFrame('hi'),
      new BinaryWebSocketFrame(new Uint8Array(200).fill(7)),
      new BinaryWebSocketFrame(new Uint8Array(70000)),
    ]
    await Promise.all([awaited.ready, staged.ready, client.ready])

    for (const frame of frames()) await awaited.channel.writeAndFlush(frame)
    for (const frame of frames()) staged.channel.writeSync(frame)
    for (const frame of frames()) client.channel.writeSync(frame)
    await staged.channel.flush()
    await client.channel.flush()
    await server.feed(Uint8Array.from(client.transport.written()))

    expect<boolean>(
      Buffer.from(staged.transport.written()).equals(
        Buffer.from(awaited.transport.written()),
      ),
    ).toBe(true)
    expect<number[]>(
      server.recorder.messages.map((frame: unknown): number =>
        frame instanceof WebSocketFrame ? frame.content.readableBytes : -1,
      ),
    ).toEqual([2, 200, 70000])
    expect<string[]>(server.errors()).toEqual([])
    expect<number>((client.transport.written()[1] ?? 0) & 0x80).toBe(0x80)

    const text = server.recorder.messages[0]
    if (!(text instanceof TextWebSocketFrame)) throw new Error('Not text')
    expect<string>(text.text()).toBe('hi')
  })
})
