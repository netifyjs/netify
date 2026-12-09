import { describe, expect, spyOn, test } from 'bun:test'

import { ByteBuf } from '../../../../src/buffer/index.ts'
import {
  FullHttpRequest,
  HttpObjectAggregator,
  HttpServerCodec,
} from '../../../../src/codec/http/index.ts'
import { Harness } from '../../../fixtures/harness/index.ts'

describe('HttpObjectAggregator', (): void => {
  test('joins a chunked request', async (): Promise<void> => {
    const harness = new Harness(
      new HttpServerCodec(),
      new HttpObjectAggregator(64),
    )

    await harness.feed(
      'POST /x HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n',
      '2\r\nde\r\n0\r\nX-Trailer: t\r\n\r\n',
    )

    const request = harness.recorder.messages[0]
    expect<number>(harness.recorder.messages.length).toBe(1)
    if (!(request instanceof FullHttpRequest)) throw new Error('Not full')
    expect<string>(request.content.toString()).toBe('abcde')
    expect<string | null>(request.headers.get('content-length')).toBe('5')
    expect<boolean>(request.headers.has('transfer-encoding')).toBe(false)
    expect<string | null>(request.trailers.get('x-trailer')).toBe('t')
  })

  test('answers 413 to an oversized request', async (): Promise<void> => {
    const declared = new Harness(
      new HttpServerCodec(),
      new HttpObjectAggregator(4),
    )
    const chunked = new Harness(
      new HttpServerCodec(),
      new HttpObjectAggregator(4),
    )

    await declared.feed(
      'POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\n\r\n0123456789GET /next HTTP/1.1\r\nHost: x\r\n\r\n',
    )
    await chunked.feed(
      'POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n3\r\ndef\r\n0\r\n\r\nGET /next HTTP/1.1\r\nHost: x\r\n\r\n',
    )

    expect<string>(declared.transport.text()).toBe(
      'HTTP/1.1 413 Request Entity Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n',
    )
    expect<boolean>(declared.transport.ended).toBe(true)
    expect<unknown[]>(declared.recorder.messages).toEqual([])
    expect<string>(chunked.transport.text()).toStartWith('HTTP/1.1 413')
    expect<unknown[]>(chunked.recorder.messages).toEqual([])
  })

  test('grows a body instead of reserving its declared length', async (): Promise<void> => {
    const size = 200_000
    const harness = new Harness(
      new HttpServerCodec(),
      new HttpObjectAggregator(64 * 1024 * 1024),
    )
    const allocate = spyOn(ByteBuf, 'allocate')

    await harness.feed(
      `POST / HTTP/1.1\r\nHost: x\r\nContent-Length: ${String(size)}\r\n\r\n`,
      'x'.repeat(100),
    )
    const reserved = Math.max(
      ...allocate.mock.calls.map(
        (call: Parameters<typeof ByteBuf.allocate>): number => call[0] ?? 0,
      ),
    )
    allocate.mockRestore()
    await harness.feed('y'.repeat(size - 100))

    const request = harness.recorder.messages[0]
    if (!(request instanceof FullHttpRequest)) throw new Error('Not full')
    expect<number>(reserved).toBe(HttpObjectAggregator.initialCapacity)
    expect<string>(request.content.toString()).toBe(
      'x'.repeat(100) + 'y'.repeat(size - 100),
    )
  })

  test('sends 100 Continue', async (): Promise<void> => {
    const harness = new Harness(
      new HttpServerCodec(),
      new HttpObjectAggregator(16),
    )

    await harness.feed(
      'PUT / HTTP/1.1\r\nHost: x\r\nExpect: 100-continue\r\nContent-Length: 2\r\n\r\n',
    )
    await harness.feed('ok')

    expect<string>(harness.transport.text()).toBe(
      'HTTP/1.1 100 Continue\r\n\r\n',
    )
    const request = harness.recorder.messages[0]
    if (!(request instanceof FullHttpRequest)) throw new Error('Not full')
    expect<boolean>(request.headers.has('expect')).toBe(false)
  })
})
