import { describe, expect, test } from 'bun:test'

import {
  FullHttpResponse,
  HttpClientCodec,
  HttpObjectAggregator,
  HttpResponse,
  HttpResponseStatus,
  HttpServerCodec,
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
        headerTimeout: 50,
      })
    const slow = new Harness(quick())
    const prompt = new Harness(quick())

    await slow.feed('GET / HTTP/1.1\r\n', 'Host: x')
    await prompt.feed('GET /one HTTP/1.1\r\nHo')
    await Bun.sleep(5)
    await prompt.feed('st: x\r\n\r\nGET /two HTTP/1.1\r\n\r\n')
    await Bun.sleep(150)

    expect<string>(slow.transport.text()).toBe(refusal('408 Request Timeout'))
    expect<boolean>(slow.transport.ended).toBe(true)
    expect<string[]>(slow.errors()).toEqual(['Header timed out'])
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

    await done.feed('GET /one HTTP/1.1\r\n\r\n')
    done.channel.writeAndFlush(finished)
    await done.feed('BROKEN\r\n\r\n')
    await half.feed('GET /one HTTP/1.1\r\n\r\n')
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
})
