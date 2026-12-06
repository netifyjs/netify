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

describe('HttpRequestEncoder', (): void => {
  test('encodes a full request', async (): Promise<void> => {
    const harness = new Harness(new HttpRequestEncoder())
    const request = new FullHttpRequest(HttpMethod.POST, '/submit', 'hi')
    request.headers.set('Host', 'example').set('Content-Length', 2)

    harness.channel.writeAndFlush(request)
    harness.channel.writeAndFlush(
      new FullHttpRequest(HttpMethod.GET, '/a HTTP/1.1\r\nHost: evil'),
    )
    await harness.channel.flushed()

    expect<string>(harness.transport.text()).toBe(
      'POST /submit HTTP/1.1\r\nHost: example\r\nContent-Length: 2\r\n\r\nhi',
    )
    expect<string[]>(harness.errors()).toEqual(['Request target is invalid'])
  })
})

describe('HttpResponseEncoder', (): void => {
  test('encodes a chunked response with trailers', async (): Promise<void> => {
    const harness = new Harness(new HttpResponseEncoder())
    const stray = new Harness(new HttpResponseEncoder())
    const head = new HttpResponse(HttpResponseStatus.OK)
    head.headers.set('Transfer-Encoding', 'chunked')

    harness.channel.write(head)
    harness.channel.write(new HttpContent('hello'))
    harness.channel.write(new HttpContent(''))
    harness.channel.writeAndFlush(
      new LastHttpContent('', new HttpHeaders([['X-Sum', '1']])),
    )
    stray.channel.writeAndFlush(new HttpContent('x'))
    await harness.channel.flushed()
    const error = stray.recorder.errors[0]

    expect<string>(harness.transport.text()).toBe(
      'HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\nX-Sum: 1\r\n\r\n',
    )
    expect<boolean>(error instanceof EncoderError).toBe(true)
    expect<string[]>(stray.errors()).toEqual(['Content is unexpected'])
  })
})
