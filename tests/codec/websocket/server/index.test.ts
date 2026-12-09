import { describe, expect, test } from 'bun:test'

import {
  FullHttpRequest,
  HttpMethod,
  HttpObjectAggregator,
  HttpResponseEncoder,
  HttpServerCodec,
} from '../../../../src/codec/http/index.ts'
import {
  CloseWebSocketFrame,
  PingWebSocketFrame,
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

  test('preserves pipelined websocket frames with newlines and requires Host', async (): Promise<void> => {
    const harness = serverHarness()
    const request = new TextEncoder().encode(
      upgrade('Sec-WebSocket-Version: 13\r\n'),
    )
    const payload = [0x61, 0x0a, 0x62, 0x0d, 0x0a, 0x63]
    const key = [0x01, 0x00, 0x02, 0x03]
    const body = WebSocketFrameEncoder.mask(
      Uint8Array.from(payload),
      Uint8Array.from(key),
    )
    const frameWithLf = [0x81, 0x80 | payload.length, ...key, ...body]

    await harness.feed(Uint8Array.from([...request, ...frameWithLf]))

    const frame = harness.recorder.messages[0]
    if (!(frame instanceof TextWebSocketFrame)) throw new Error('Not text')
    expect<string>(frame.text()).toBe('a\nb\r\nc')
    expect<string[]>(harness.errors()).toEqual([])

    const hostless = new Harness(
      new HttpResponseEncoder(),
      new WebSocketServerProtocolHandler('/ws'),
    )
    const raw = new FullHttpRequest(HttpMethod.GET, '/ws')
    raw.headers
      .set('Upgrade', 'websocket')
      .set('Connection', 'Upgrade')
      .set('Sec-WebSocket-Key', 'dGhlIHNhbXBsZSBub25jZQ==')
      .set('Sec-WebSocket-Version', '13')
    hostless.channel.receive(raw, 0)
    await hostless.channel.closed

    const reply = hostless.transport.text()
    expect<string>(reply).toStartWith('HTTP/1.1 400 Bad Request\r\n')
    expect<boolean>(hostless.transport.ended).toBe(true)
  })

  test('skips pong replies after close is sent', (): void => {
    const harness = new Harness(new WebSocketServerProtocolHandler('/ws'))
    const outgoing: unknown[] = []
    harness.channel.pipeline.addFirst('tap', {
      /**
       * Records outbound frames
       * @param context unused
       * @param message outbound frame
       */
      write: (context, message: unknown): void => {
        outgoing.push(message)
      },
    })

    harness.channel.write(new CloseWebSocketFrame(1000))
    harness.channel.receive(new PingWebSocketFrame('hi'), 2)

    expect<number>(outgoing.length).toBe(1)
    expect<boolean>(outgoing[0] instanceof CloseWebSocketFrame).toBe(true)
  })

  test('enforces allowedOrigins with 403 and forwards pings with autoPong false', async (): Promise<void> => {
    const allowed = new Harness(
      new HttpServerCodec(),
      new HttpObjectAggregator(1024),
      new WebSocketServerProtocolHandler({
        /**
         * Upgrade path
         */
        path: '/ws',
        /**
         * Allowed origin list
         */
        allowedOrigins: ['https://app.example.com'],
        /**
         * Let downstream handle pings
         */
        autoPong: false,
      }),
    )
    await allowed.feed(
      Uint8Array.from([
        ...new TextEncoder().encode(
          upgrade(
            'Sec-WebSocket-Version: 13\r\nOrigin: https://app.example.com\r\n',
          ),
        ),
        ...masked(0x89, [0x70]),
      ]),
    )

    const text = allowed.transport.text()
    expect<string>(text).toStartWith('HTTP/1.1 101 Switching Protocols\r\n')
    expect<boolean>(
      allowed.recorder.messages[0] instanceof PingWebSocketFrame,
    ).toBe(true)
    expect<number[]>(allowed.transport.written().slice(-3)).not.toEqual([
      0x8a, 0x01, 0x70,
    ])

    const rejected = new Harness(
      new HttpServerCodec(),
      new HttpObjectAggregator(1024),
      new WebSocketServerProtocolHandler({
        /**
         * Upgrade path
         */
        path: '/ws',
        /**
         * Predicate checking origin prefix
         */
        allowedOrigins: (origin: string): boolean =>
          origin.endsWith('.example.com'),
      }),
    )
    await rejected.feed(
      upgrade('Sec-WebSocket-Version: 13\r\nOrigin: https://evil.test\r\n'),
    )
    expect<string>(rejected.transport.text()).toStartWith(
      'HTTP/1.1 403 Forbidden\r\n',
    )
    expect<boolean>(rejected.transport.ended).toBe(true)

    const missing = new Harness(
      new HttpServerCodec(),
      new HttpObjectAggregator(1024),
      new WebSocketServerProtocolHandler({
        /**
         * Upgrade path
         */
        path: '/ws',
        /**
         * Allowed origin list
         */
        allowedOrigins: ['https://app.example.com'],
      }),
    )
    await missing.feed(upgrade('Sec-WebSocket-Version: 13\r\n'))
    expect<string>(missing.transport.text()).toStartWith(
      'HTTP/1.1 403 Forbidden\r\n',
    )
    expect<boolean>(missing.transport.ended).toBe(true)
  })
})
