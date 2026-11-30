import { describe, expect, test } from 'bun:test'

import {
  HttpObjectAggregator,
  HttpServerCodec,
} from '../../../../src/codec/http/index.ts'
import {
  TextWebSocketFrame,
  WebSocketFrameEncoder,
  WebSocketServerProtocolHandler,
} from '../../../../src/codec/websocket/index.ts'
import { Harness } from '../../../fixtures/harness/index.ts'

/**
 * Upgrade request with a fixed key
 * @param extra more headers, each ending in CRLF
 */
const upgrade = (extra: string): string =>
  `GET /ws HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n${extra}\r\n`

/**
 * Masks a short payload the way a client would
 * @param first FIN bit and opcode
 * @param payload bytes before masking
 */
const masked = (first: number, payload: readonly number[]): number[] => {
  const key = [9, 8, 7, 6]

  const body = WebSocketFrameEncoder.mask(
    Uint8Array.from(payload),
    Uint8Array.from(key),
  )
  return [first, 0x80 | payload.length, ...key, ...body]
}

/**
 * Server pipeline ready to take an upgrade
 */
const serverHarness = (): Harness =>
  new Harness(
    new HttpServerCodec(),
    new HttpObjectAggregator(1024),
    new WebSocketServerProtocolHandler('/ws'),
  )

describe('WebSocketServerProtocolHandler', (): void => {
  test('keeps frames that arrive with the handshake', async (): Promise<void> => {
    const harness = serverHarness()
    const request = new TextEncoder().encode(
      upgrade('Sec-WebSocket-Version: 13\r\n'),
    )

    await harness.feed(
      Uint8Array.from([
        ...request,
        ...masked(0x81, [0x68, 0x69]),
        ...masked(0x89, [0x70]),
      ]),
    )

    const text = harness.transport.text()
    expect<string>(text).toStartWith('HTTP/1.1 101 Switching Protocols\r\n')
    expect<string>(text).toContain(
      'Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n',
    )
    expect<number[]>(harness.transport.written().slice(-3)).toEqual([
      0x8a, 0x01, 0x70,
    ])
    expect<string[]>(harness.channel.pipeline.names()).toEqual([
      'wsencoder',
      'wsdecoder',
      'handler2',
      'end',
    ])
    expect<string[]>(harness.recorder.events).toContain('end:event')
    const frame = harness.recorder.messages[0]
    if (!(frame instanceof TextWebSocketFrame)) throw new Error('Not text')
    expect<string>(frame.text()).toBe('hi')
  })

  test('asks for version 13', async (): Promise<void> => {
    const harness = serverHarness()

    await harness.feed(upgrade('Sec-WebSocket-Version: 8\r\n'))

    expect<string>(harness.transport.text()).toStartWith(
      'HTTP/1.1 426 Upgrade Required\r\n',
    )
    expect<string>(harness.transport.text()).toContain(
      'Sec-WebSocket-Version: 13\r\n',
    )
    expect<boolean>(harness.transport.ended).toBe(true)
  })

  test('closes on a close frame or a protocol error', async (): Promise<void> => {
    const cases: [number[], number[], string[]][] = [
      [masked(0x88, [0x03, 0xe8]), [0x88, 0x02, 0x03, 0xe8], []],
      [[0x81, 0x00], [0x88, 0x02, 0x03, 0xea], ['Frame is not masked']],
    ]

    for (const [input, reply, errors] of cases) {
      const harness = serverHarness()
      await harness.feed(upgrade('Sec-WebSocket-Version: 13\r\n'))
      const before = harness.transport.written().length

      await harness.feed(input)

      expect<number[]>(harness.transport.written().slice(before)).toEqual(reply)
      expect<string[]>(harness.errors()).toEqual(errors)
      expect<boolean>(harness.transport.ended).toBe(true)
    }
  })
})
