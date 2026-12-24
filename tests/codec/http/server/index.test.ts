import { describe, expect, test } from 'bun:test'

import {
  FullHttpResponse,
  HttpClientCodec,
  HttpObjectAggregator,
  HttpResponse,
  HttpResponseStatus,
  HttpServerCodec,
  LastHttpContent,
} from '../../../../src/codec/http/index.ts'
import { Harness } from '../../../fixtures/harness/index.ts'

/**
 * Full reply to a refused request
 * @param status code and reason phrase
 */
const refusal = (status: string): string =>
  `HTTP/1.1 ${status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n`

/**
 * Server codec with tiny limits
 */
const tight = (): HttpServerCodec =>
  new HttpServerCodec({
    /**
     * Shorter than the long request line
     */
    maxInitialLineLength: 32,
    /**
     * Smaller than the big header
     */
    maxHeaderSize: 32,
  })

describe('HttpServerCodec', (): void => {
  test('answers refused requests and closes', async (): Promise<void> => {
    const cases: [string, string, string][] = [
      ['NOT A REQUEST\r\n\r\n', '400 Bad Request', 'Request line is invalid'],
      [
        'POST / HTTP/1.1\r\nContent-Length: x\r\n\r\n',
        '400 Bad Request',
        'Content length is invalid',
      ],
      [
        `GET /${'a'.repeat(40)} HTTP/1.1\r\n\r\n`,
        '414 Request-URI Too Long',
        'Line is too long',
      ],
      [
        `GET / HTTP/1.1\r\nX-Big: ${'a'.repeat(40)}\r\n\r\n`,
        '431 Request Header Fields Too Large',
        'Header is too large',
      ],
      [
        'POST / HTTP/1.1\r\nTransfer-Encoding: gzip\r\n\r\n',
        '501 Not Implemented',
        'Transfer encoding is unsupported',
      ],
      [
        'GET / HTTP/2.0\r\n\r\n',
        '505 HTTP Version Not Supported',
        'Version is unsupported',
      ],
    ]
    const silent = new Harness(
      new HttpServerCodec({ answerBadRequests: false }),
    )
    const client = new Harness(new HttpClientCodec())

    for (const [request, status, message] of cases) {
      const plain = new Harness(tight())
      const joined = new Harness(tight(), new HttpObjectAggregator(64))

      for (const harness of [plain, joined]) {
        await harness.feed(request, 'GET /next HTTP/1.1\r\n\r\n')

        expect<string>(harness.transport.text()).toBe(refusal(status))
        expect<boolean>(harness.transport.ended).toBe(true)
        expect<string[]>(harness.errors()).toEqual([message])
        expect<unknown[]>(harness.recorder.messages).toEqual([])
      }
    }

    await silent.feed('NOT A REQUEST\r\n\r\n')
    await client.feed('NOT A RESPONSE\r\n\r\n')

    expect<string>(silent.transport.text()).toBe('')
    expect<boolean>(silent.transport.ended).toBe(true)
    expect<string[]>(silent.errors()).toEqual(['Request line is invalid'])
    expect<string>(client.transport.text()).toBe('')
    expect<string[]>(client.errors()).toEqual(['Status line is invalid'])
  })

  test('answers 408 to a head that takes too long', async (): Promise<void> => {
    const quick = (): HttpServerCodec =>
      new HttpServerCodec({
        /**
         * Short enough to wait out
         */
        headerTimeout: 200,
      })
    const slow = new Harness(quick())
    const slowChunk = new Harness(quick())
    const slowTrailer = new Harness(quick())
    const prompt = new Harness(quick())

    await slow.feed('GET / HTTP/1.1\r\n', 'Host: x')
    await slowChunk.feed(
      'POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n1',
    )
    await slowTrailer.feed(
      'POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nX-Slow: a',
    )
    await prompt.feed('GET /one HTTP/1.1\r\nHo')
    await Bun.sleep(5)
    await prompt.feed('st: x\r\n\r\nGET /two HTTP/1.1\r\nHost: x\r\n\r\n')
    await Bun.sleep(450)

    expect<string>(slow.transport.text()).toBe(refusal('408 Request Timeout'))
    expect<boolean>(slow.transport.ended).toBe(true)
    expect<string[]>(slow.errors()).toEqual(['Header timed out'])
    expect<string>(slowChunk.transport.text()).toBe(
      refusal('408 Request Timeout'),
    )
    expect<boolean>(slowChunk.transport.ended).toBe(true)
    expect<string[]>(slowChunk.errors()).toEqual(['Header timed out'])
    expect<string>(slowTrailer.transport.text()).toBe(
      refusal('408 Request Timeout'),
    )
    expect<boolean>(slowTrailer.transport.ended).toBe(true)
    expect<string[]>(slowTrailer.errors()).toEqual(['Header timed out'])
    expect<number>(prompt.recorder.messages.length).toBe(4)
    expect<boolean>(prompt.transport.ended).toBe(false)
    expect<string[]>(prompt.errors()).toEqual([])
    expect<() => HttpServerCodec>(
      (): HttpServerCodec => new HttpServerCodec({ headerTimeout: -1 }),
    ).toThrow('Timeout is invalid')
  })

  test('keeps the answer out of a half written response', async (): Promise<void> => {
    const done = new Harness(new HttpServerCodec())
    const half = new Harness(new HttpServerCodec())
    const finished = new FullHttpResponse(HttpResponseStatus.OK)
    finished.setContentLength(0)
    const head = new HttpResponse(HttpResponseStatus.OK)
    head.setContentLength(5)

    await done.feed('GET /one HTTP/1.1\r\nHost: x\r\n\r\n')
    done.channel.writeAndFlush(finished)
    await done.feed('BROKEN\r\n\r\n')
    await half.feed('GET /one HTTP/1.1\r\nHost: x\r\n\r\n')
    half.channel.write(head)
    half.channel.flush()
    await half.feed('BROKEN\r\n\r\n')

    expect<string>(done.transport.text()).toBe(
      `HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n${refusal('400 Bad Request')}`,
    )
    expect<string>(half.transport.text()).toBe(
      'HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n',
    )
    expect<boolean[]>([done.transport.ended, half.transport.ended]).toEqual([
      true,
      true,
    ])
    expect<string[]>(half.errors()).toEqual(['Request line is invalid'])
  })

  test('enforces maxHeaderCount and maxTrailerCount in both decode paths', async (): Promise<void> => {
    const direct = new Harness(
      new HttpServerCodec({
        /**
         * Allow at most 2 headers
         */
        maxHeaderCount: 2,
      }),
    )
    await direct.feed('GET / HTTP/1.1\r\nHost: x\r\nA: 1\r\nB: 2\r\n\r\n')

    expect<string>(direct.transport.text()).toBe(
      refusal('431 Request Header Fields Too Large'),
    )
    expect<string[]>(direct.errors()).toEqual(['Too many headers'])
    expect<boolean>(direct.transport.ended).toBe(true)

    const split = new Harness(
      new HttpServerCodec({
        /**
         * Allow at most 2 headers
         */
        maxHeaderCount: 2,
      }),
    )
    await split.feed('GET / HTTP/1.1\r\nHost: x\r\nA: ')
    await split.feed('1\r\nB: 2\r\n\r\n')

    expect<string>(split.transport.text()).toBe(
      refusal('431 Request Header Fields Too Large'),
    )
    expect<string[]>(split.errors()).toEqual(['Too many headers'])

    const trailers = new Harness(
      new HttpServerCodec({
        /**
         * Allow at most 1 trailer
         */
        maxTrailerCount: 1,
      }),
    )
    await trailers.feed(
      'POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nX-A: 1\r\nX-B: 2\r\n\r\n',
    )

    expect<string[]>(trailers.errors()).toEqual(['Too many trailers'])
    expect<boolean>(trailers.transport.ended).toBe(true)
  })

  test('closes after maxRequestsPerConnection and idle keepAliveTimeout', async (): Promise<void> => {
    const limited = new Harness(
      new HttpServerCodec({
        /**
         * Close after 2 responses
         */
        maxRequestsPerConnection: 2,
      }),
    )
    const first = new FullHttpResponse(HttpResponseStatus.OK)
    first.setContentLength(0)
    const second = new FullHttpResponse(HttpResponseStatus.OK)
    second.setContentLength(0)

    await limited.feed('GET /1 HTTP/1.1\r\nHost: x\r\n\r\n')
    limited.channel.writeAndFlush(first)
    expect<boolean>(limited.transport.ended).toBe(false)

    await limited.feed('GET /2 HTTP/1.1\r\nHost: x\r\n\r\n')
    limited.channel.writeAndFlush(second)
    expect<boolean>(limited.transport.ended).toBe(true)
    expect<string>(limited.transport.text()).toBe(
      'HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n',
    )

    const idle = new Harness(
      new HttpServerCodec({
        /**
         * Close idle connections after 40 ms
         */
        keepAliveTimeout: 40,
      }),
    )
    const reply = new FullHttpResponse(HttpResponseStatus.OK)
    reply.setContentLength(0)

    await idle.feed('GET /1 HTTP/1.1\r\nHost: x\r\n\r\n')
    idle.channel.writeAndFlush(reply)
    await Bun.sleep(15)
    await idle.feed('GET /2 HTTP/1.1\r\nHost: x\r\n\r\n')
    expect<boolean>(idle.transport.ended).toBe(false)

    const replyTwo = new FullHttpResponse(HttpResponseStatus.OK)
    replyTwo.setContentLength(0)
    idle.channel.writeAndFlush(replyTwo)
    await Bun.sleep(80)
    expect<boolean>(idle.transport.ended).toBe(true)
  })

  test('keeps shared response headers clean at the request cap and waits for pipelined requests before idling', async (): Promise<void> => {
    const shared = new FullHttpResponse(HttpResponseStatus.OK)
    shared.setContentLength(0)
    const capped = new Harness(
      new HttpServerCodec({
        /**
         * Close after 1 response
         */
        maxRequestsPerConnection: 1,
      }),
    )

    await capped.feed('GET / HTTP/1.1\r\nHost: x\r\n\r\n')
    capped.channel.writeAndFlush(shared)

    expect<string | null>(shared.headers.get('Connection')).toBeNull()
    expect<string>(capped.transport.text()).toBe(
      'HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n',
    )
    expect<boolean>(capped.transport.ended).toBe(true)

    const pipelined = new Harness(
      new HttpServerCodec({
        /**
         * Tight idle timeout between requests
         */
        keepAliveTimeout: 40,
      }),
    )
    await pipelined.feed(
      'GET /1 HTTP/1.1\r\nHost: x\r\n\r\nGET /2 HTTP/1.1\r\nHost: x\r\n\r\n',
    )
    pipelined.channel.writeAndFlush(shared)
    await Bun.sleep(70)
    expect<boolean>(pipelined.transport.ended).toBe(false)

    pipelined.channel.writeAndFlush(shared)
    await Bun.sleep(70)
    expect<boolean>(pipelined.transport.ended).toBe(true)
  })

  test('times out silent connections and stalled request bodies with 408', async (): Promise<void> => {
    const quick = (): HttpServerCodec =>
      new HttpServerCodec({
        /**
         * Short request deadline
         */
        headerTimeout: 40,
      })
    const zeroByte = new Harness(quick())
    const stalledFixed = new Harness(quick())
    const stalledChunkData = new Harness(quick())
    const secondBody = new Harness(quick())

    await stalledFixed.feed(
      'POST /upload HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\n\r\nabc',
    )
    await stalledChunkData.feed(
      'POST /stream HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhi',
    )
    await secondBody.feed(
      'GET /first HTTP/1.1\r\nHost: x\r\n\r\nPOST /second HTTP/1.1\r\nHost: x\r\nContent-Length: 8\r\n\r\n',
    )
    await Bun.sleep(100)

    for (const harness of [
      zeroByte,
      stalledFixed,
      stalledChunkData,
      secondBody,
    ]) {
      expect<string>(harness.transport.text()).toBe(
        refusal('408 Request Timeout'),
      )
      expect<boolean>(harness.transport.ended).toBe(true)
      expect<string[]>(harness.errors()).toEqual(['Header timed out'])
    }
  })

  test('keeps a steady upload going past headerTimeout and cuts a slow drip', async (): Promise<void> => {
    const limited = (minBodyRate?: number): HttpServerCodec =>
      new HttpServerCodec({
        /**
         * Far shorter than the upload
         */
        headerTimeout: 60,
        ...(minBodyRate === undefined ? {} : { minBodyRate }),
      })
    const head = 'POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 400\r\n\r\n'
    const steady = new Harness(limited())
    const drip = new Harness(limited())
    const lenient = new Harness(limited(0))

    for (const harness of [steady, drip, lenient]) {
      await harness.feed(head)
    }

    for (let round = 0; round < 20; round++) {
      await Bun.sleep(10)
      await steady.feed('x'.repeat(20))
      await drip.feed('x')
      await lenient.feed('x')
    }

    expect<string>(steady.transport.text()).toBe('')
    expect<unknown>(steady.recorder.messages.at(-1)).toBeInstanceOf(
      LastHttpContent,
    )
    expect<string>(drip.transport.text()).toBe(refusal('408 Request Timeout'))
    expect<string>(lenient.transport.text()).toBe('')

    await Bun.sleep(150)
    expect<string>(lenient.transport.text()).toBe(
      refusal('408 Request Timeout'),
    )
    expect<string[]>(steady.errors()).toEqual([])
    expect<() => HttpServerCodec>((): HttpServerCodec => limited(-1)).toThrow(
      'Limit is invalid',
    )
  })
})
