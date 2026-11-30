import { describe, expect, test } from 'bun:test'

import {
  FullHttpRequest,
  FullHttpResponse,
  HttpClientCodec,
  HttpMethod,
  HttpObjectAggregator,
} from '../../../../src/codec/http/index.ts'
import { Harness } from '../../../fixtures/harness/index.ts'

describe('HttpClientCodec', (): void => {
  test('reads no body for a HEAD response', async (): Promise<void> => {
    const harness = new Harness(
      new HttpClientCodec(),
      new HttpObjectAggregator(64),
    )
    await harness.ready

    await harness.channel.writeAndFlush(
      new FullHttpRequest(HttpMethod.HEAD, '/'),
    )
    await harness.channel.writeAndFlush(
      new FullHttpRequest(HttpMethod.GET, '/'),
    )
    await harness.feed(
      'HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n',
      'HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok',
    )

    const bodies = harness.recorder.messages.map((message: unknown): string =>
      message instanceof FullHttpResponse ? message.content.toString() : '?',
    )
    expect<string>(harness.transport.text()).toBe(
      'HEAD / HTTP/1.1\r\n\r\nGET / HTTP/1.1\r\n\r\n',
    )
    expect<string[]>(bodies).toEqual(['', 'ok'])
    const head = harness.recorder.messages[0]
    if (!(head instanceof FullHttpResponse)) throw new Error('Not full')
    expect<number | null>(head.contentLength()).toBe(5)
  })
})
