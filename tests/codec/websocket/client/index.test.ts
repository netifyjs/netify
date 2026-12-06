import { describe, expect, test } from 'bun:test'

import {
  HttpClientCodec,
  HttpObjectAggregator,
} from '../../../../src/codec/http/index.ts'
import {
  TextWebSocketFrame,
  WebSocketClientProtocolHandler,
  WebSocketKey,
} from '../../../../src/codec/websocket/index.ts'
import { Harness } from '../../../fixtures/harness/index.ts'

/**
 * Client pipeline ready to do the upgrade
 */
const clientHarness = (): Harness =>
  new Harness(
    new HttpClientCodec(),
    new HttpObjectAggregator(1024),
    new WebSocketClientProtocolHandler({
      uri: 'ws://example.com:8080/chat?room=1',
      subprotocols: ['chat'],
    }),
  )

/**
 * Fishes the key out of the upgrade request it sent
 * @param harness harness that sent the request
 */
const keyOf = (harness: Harness): WebSocketKey => {
  const match = /Sec-WebSocket-Key: (\S+)\r\n/.exec(harness.transport.text())

  return new WebSocketKey(match?.[1] ?? '')
}

describe('WebSocketClientProtocolHandler', (): void => {
  test('keeps frames that arrive with the handshake', async (): Promise<void> => {
    const harness = clientHarness()
    await harness.channel.flushed()
    const accept = keyOf(harness).accept()
    const response = new TextEncoder().encode(
      `HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\nSec-WebSocket-Protocol: chat\r\n\r\n`,
    )
    const before = harness.transport.written().length

    await harness.feed(Uint8Array.from([...response, 0x81, 0x02, 0x68, 0x69]))
    harness.channel.writeAndFlush(new TextWebSocketFrame('yo'))
    await harness.channel.flushed()

    const request = harness.transport.text()
    expect<string>(request).toStartWith('GET /chat?room=1 HTTP/1.1\r\n')
    expect<string>(request).toContain('Host: example.com:8080\r\n')
    expect<string>(request).toContain('Sec-WebSocket-Protocol: chat\r\n')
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
    const sent = harness.transport.written().slice(before)
    expect<number[]>(sent.slice(0, 2)).toEqual([0x81, 0x82])
  })

  test('refuses a wrong accept key', async (): Promise<void> => {
    const harness = clientHarness()
    await harness.channel.flushed()

    await harness.feed(
      'HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: wrong\r\n\r\n',
    )

    expect<string[]>(harness.errors()).toEqual(['Accept key is invalid'])
    expect<boolean>(harness.transport.ended).toBe(true)
  })
})
