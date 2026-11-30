import { describe, expect, test } from 'bun:test'

import {
  FullHttpRequest,
  HttpContent,
  HttpHeaders,
  HttpMethod,
  HttpRequestEncoder,
  HttpResponse,
  HttpResponseEncoder,
  HttpResponseStatus,
  LastHttpContent,
} from '../../../../src/codec/http/index.ts'
import { EncoderError } from '../../../../src/codec/index.ts'
import { Harness } from '../../../fixtures/harness/index.ts'
import { caught } from '../../../fixtures/rejection/index.ts'

describe('HttpRequestEncoder', (): void => {
  test('encodes a full request', async (): Promise<void> => {
    const harness = new Harness(new HttpRequestEncoder())
    const request = new FullHttpRequest(HttpMethod.POST, '/submit', 'hi')
    request.headers.set('Host', 'example').set('Content-Length', 2)

    await harness.channel.writeAndFlush(request)
    const error = await caught(
      harness.channel.writeAndFlush(
        new FullHttpRequest(HttpMethod.GET, '/a HTTP/1.1\r\nHost: evil'),
      ),
    )

    expect<string>(harness.transport.text()).toBe(
      'POST /submit HTTP/1.1\r\nHost: example\r\nContent-Length: 2\r\n\r\nhi',
    )
    expect<string>(error.message).toBe('Request target is invalid')
  })
})

describe('HttpResponseEncoder', (): void => {
  test('encodes a chunked response with trailers', async (): Promise<void> => {
    const harness = new Harness(new HttpResponseEncoder())
    const stray = new Harness(new HttpResponseEncoder())
    const head = new HttpResponse(HttpResponseStatus.OK)
    head.headers.set('Transfer-Encoding', 'chunked')

    void harness.channel.write(head)
    void harness.channel.write(new HttpContent('hello'))
    void harness.channel.write(new HttpContent(''))
    await harness.channel.writeAndFlush(
      new LastHttpContent('', new HttpHeaders([['X-Sum', '1']])),
    )
    const error = await caught(
      stray.channel.writeAndFlush(new HttpContent('x')),
    )

    expect<string>(harness.transport.text()).toBe(
      'HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\nX-Sum: 1\r\n\r\n',
    )
    expect<boolean>(error instanceof EncoderError).toBe(true)
    expect<string>(error.message).toBe('Content is unexpected')
  })
})
