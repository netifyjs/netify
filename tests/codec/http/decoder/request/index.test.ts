import { describe, expect, test } from 'bun:test'

import {
  HttpContent,
  HttpDecoderError,
  HttpMethod,
  HttpRequest,
  HttpRequestDecoder,
  HttpResponseStatus,
  LastHttpContent,
} from '../../../../../src/codec/index.ts'
import { DecoderError } from '../../../../../src/error/index.ts'
import { Harness } from '../../../../fixtures/harness/index.ts'

/**
 * Every body chunk the harness got, joined up
 * @param harness harness that did the decoding
 */
const bodyOf = (harness: Harness): string =>
  harness.recorder.messages
    .filter(
      (message: unknown): message is HttpContent =>
        message instanceof HttpContent,
    )
    .map((message: HttpContent): string => message.content.toString())
    .join('')

describe('HttpRequestDecoder', (): void => {
  test('decodes pipelined requests', async (): Promise<void> => {
    const raw = new TextEncoder().encode(
      'POST /one?q=1 HTTP/1.1\r\nHost: example\r\nContent-Length: 11\r\n\r\nhello worldGET /two HTTP/1.1\r\nHost: example\r\n\r\n',
    )
    const whole = new Harness(new HttpRequestDecoder())
    const split = new Harness(new HttpRequestDecoder())

    await whole.feed(raw)
    await split.feed(...[...raw].map((byte: number): number[] => [byte]))

    for (const harness of [whole, split]) {
      const requests = harness.recorder.messages.filter(
        (message: unknown): message is HttpRequest =>
          message instanceof HttpRequest,
      )
      const last = harness.recorder.messages.at(-1)
      expect<string[]>(
        requests.map((request: HttpRequest): string => request.uri),
      ).toEqual(['/one?q=1', '/two'])
      expect<HttpMethod | undefined>(requests[0]?.method).toBe(HttpMethod.POST)
      expect<string | null | undefined>(requests[0]?.headers.get('host')).toBe(
        'example',
      )
      expect<string>(bodyOf(harness)).toBe('hello world')
      expect<boolean>(last instanceof LastHttpContent).toBe(true)
    }
  })

  test('decodes a chunked body with trailers', async (): Promise<void> => {
    const chunks = [
      'POST /c HTTP/1.1\r\nHost: example\r\nTransfer-Encoding: chunked\r\n\r\n5\r',
      '\nhello\r\n6;ext=1\r\n wor',
      'ld\r\n0\r\nChecksum: abc\r',
      '\n\r\n',
    ]
    const split = new Harness(new HttpRequestDecoder())
    const dripped = new Harness(new HttpRequestDecoder())

    await split.feed(...chunks)
    await dripped.feed(
      ...[...new TextEncoder().encode(chunks.join(''))].map(
        (byte: number): number[] => [byte],
      ),
    )

    for (const harness of [split, dripped]) {
      const request = harness.recorder.messages[0]
      const last = harness.recorder.messages.at(-1)
      if (!(request instanceof HttpRequest)) throw new Error('Not a request')
      if (!(last instanceof LastHttpContent)) throw new Error('Not last')
      expect<string>(bodyOf(harness)).toBe('hello world')
      expect<boolean>(request.isKeepAlive()).toBe(true)
      expect<string | null>(last.trailers.get('checksum')).toBe('abc')
    }
  })

  test('enforces size limits', async (): Promise<void> => {
    const line = new Harness(
      new HttpRequestDecoder({
        /**
         * Short enough to trip on a normal request line
         */
        maxInitialLineLength: 16,
      }),
    )
    const header = new Harness(
      new HttpRequestDecoder({
        /**
         * Tiny header budget
         */
        maxHeaderSize: 32,
      }),
    )
    const chunk = new Harness(
      new HttpRequestDecoder({
        /**
         * Smaller than the chunk sent
         */
        maxChunkSize: 4,
      }),
    )

    await line.feed('GET /aaaaaaaaaaaaaaaaaaaa', 'aaaa HTTP/1.1\r\n\r\n')
    await header.feed(
      'GET / HTTP/1.1\r\nX-A: 0123456789\r\n',
      'X-B: 0123456789\r\nX-C: 0123456789\r\n\r\n',
    )
    await chunk.feed(
      'POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n',
    )

    expect<string[]>(line.errors()).toEqual(['Line is too long'])
    expect<unknown[]>(line.recorder.messages).toEqual([])
    expect<string[]>(header.errors()).toEqual(['Header is too large'])
    expect<string[]>(chunk.errors()).toEqual([])
    expect<string[]>(
      chunk.recorder.messages
        .filter(
          (message: unknown): message is HttpContent =>
            message instanceof HttpContent,
        )
        .map((message: HttpContent): string => message.content.toString()),
    ).toEqual(['hell', 'o', ''])
  })

  test('refuses malformed, ambiguous and cut off requests', async (): Promise<void> => {
    const malformed = new Harness(new HttpRequestDecoder())
    const cut = new Harness(new HttpRequestDecoder())

    await malformed.feed(
      'NOT A REQUEST\r\n\r\n',
      'GET / HTTP/1.1\r\nHost: x\r\n\r\n',
    )
    await cut.feed(
      'POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\n\r\nabc',
    )
    cut.channel.ended()
    await cut.channel.closed

    expect<string[]>(malformed.errors()).toEqual(['Request line is invalid'])
    expect<unknown[]>(malformed.recorder.messages).toEqual([])
    expect<string[]>(cut.errors()).toEqual(['Message is incomplete'])

    const cases: [string, string][] = [
      ['Transfer-Encoding: \vchunked', 'Header is invalid'],
      ['Transfer-Encoding:\r\n chunked', 'Header is invalid'],
      ['X-Fold: a\r\n b', 'Header is invalid'],
      ['X-Control: a\x07b', 'Header is invalid'],
      ['X-Del: a\x7fb', 'Header is invalid'],
      ['Transfer-Encoding: chunked, gzip', 'Transfer encoding is unsupported'],
      ['Content-Length:', 'Content length is invalid'],
      ['Content-Length: \f3', 'Header is invalid'],
      ['Content-Length: 3\r\nContent-Length: 4', 'Content length is invalid'],
      [
        'Content-Length: 5\r\nTransfer-Encoding: chunked',
        'Transfer encoding and content length conflict',
      ],
    ]
    const old = new Harness(new HttpRequestDecoder())
    const target = new Harness(new HttpRequestDecoder())

    for (const [header, message] of cases) {
      const harness = new Harness(new HttpRequestDecoder())
      await harness.feed(
        `POST / HTTP/1.1\r\nHost: x\r\n${header}\r\n\r\n0\r\n\r\nGET /hidden HTTP/1.1\r\nHost: x\r\n\r\n`,
      )

      expect<string[]>(harness.errors()).toEqual([message])
      expect<unknown[]>(harness.recorder.messages).toEqual([])
    }

    await old.feed('POST / HTTP/1.0\r\nTransfer-Encoding: chunked\r\n\r\n')
    await target.feed('GET /a\0b HTTP/1.1\r\nHost: x\r\n\r\n')

    expect<string[]>(old.errors()).toEqual(['Transfer encoding is unsupported'])
    expect<string[]>(target.errors()).toEqual(['Request line is invalid'])

    const coded = new Harness(new HttpRequestDecoder())
    await coded.feed(
      'POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: gzip, chunked\r\n\r\n0\r\n\r\n',
    )
    const tabbed = new Harness(new HttpRequestDecoder())
    await tabbed.feed('GET\t/\tHTTP/1.1\r\nHost: x\r\n\r\n')
    const bareLfChunk = new Harness(new HttpRequestDecoder())
    await bareLfChunk.feed(
      'POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n1\na\r\n0\r\n\r\n',
    )
    const bareLfLine = new Harness(new HttpRequestDecoder())
    await bareLfLine.feed('GET / HTTP/1.1\nHost: x\r\n\r\n')
    const bareLfHeader = new Harness(new HttpRequestDecoder())
    await bareLfHeader.feed('GET / HTTP/1.1\r\nHost: x\n\r\n')
    const bareLfTrailer = new Harness(new HttpRequestDecoder())
    await bareLfTrailer.feed(
      'POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nX-End: 1\n\r\n',
    )
    const noHost = new Harness(new HttpRequestDecoder())
    await noHost.feed('GET / HTTP/1.1\r\n\r\n')
    const twoHosts = new Harness(new HttpRequestDecoder())
    await twoHosts.feed('GET / HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n')

    expect<string[]>(coded.errors()).toEqual([
      'Transfer encoding is unsupported',
    ])
    expect<string[]>(tabbed.errors()).toEqual(['Request line is invalid'])
    expect<string[]>(bareLfChunk.errors()).toEqual(['Chunk size is invalid'])
    expect<string[]>(bareLfLine.errors()).toEqual(['Request line is invalid'])
    expect<string[]>(bareLfHeader.errors()).toEqual(['Header is invalid'])
    expect<string[]>(bareLfTrailer.errors()).toEqual(['Header is invalid'])
    expect<string[]>(noHost.errors()).toEqual(['Host header is invalid'])
    expect<string[]>(twoHosts.errors()).toEqual(['Host header is invalid'])
  })

  test('rejects trailing whitespace on chunk size without extensions and bounds header scans', async (): Promise<void> => {
    const spaces = new Harness(new HttpRequestDecoder())
    const tab = new Harness(new HttpRequestDecoder())
    const extended = new Harness(new HttpRequestDecoder())

    await spaces.feed(
      'POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n4   \r\ntest\r\n0\r\n\r\n',
    )
    await tab.feed(
      'POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n4\t\r\ntest\r\n0\r\n\r\n',
    )
    await extended.feed(
      'POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n4 ;ext=1\r\ntest\r\n0\r\n\r\n',
    )

    expect<boolean>(spaces.recorder.errors[0] instanceof DecoderError).toBe(
      true,
    )
    expect<string[]>(spaces.errors()).toEqual(['Chunk size is invalid'])
    expect<boolean>(tab.recorder.errors[0] instanceof DecoderError).toBe(true)
    expect<string[]>(tab.errors()).toEqual(['Chunk size is invalid'])
    expect<string[]>(extended.errors()).toEqual([])
    expect<string>(bodyOf(extended)).toBe('test')

    const oversized = new Harness(
      new HttpRequestDecoder({
        /**
         * Small header cap
         */
        maxHeaderSize: 64,
      }),
    )
    const payload = 'a'.repeat(1024 * 1024)

    await oversized.feed('POST / HTTP/1.1\r\nHost: x\r\n', `X-Big: ${payload}`)

    const failure = oversized.recorder.errors[0]
    if (!(failure instanceof HttpDecoderError)) {
      throw new Error('Not an HTTP decoder error')
    }

    expect<string[]>(oversized.errors()).toEqual(['Header is too large'])
    expect<HttpResponseStatus>(failure.status).toBe(
      HttpResponseStatus.REQUEST_HEADER_FIELDS_TOO_LARGE,
    )
  })

  test('validates Host header syntax per RFC 9110', async (): Promise<void> => {
    const valid = [
      'GET / HTTP/1.1\r\nHost: example.com\r\n\r\n',
      'GET / HTTP/1.1\r\nHost: example.com:8080\r\n\r\n',
      'GET / HTTP/1.1\r\nHost: example.com:0\r\n\r\n',
      'GET / HTTP/1.1\r\nHost: example.com:65535\r\n\r\n',
      'GET / HTTP/1.1\r\nHost: 127.0.0.1:443\r\n\r\n',
      'GET / HTTP/1.1\r\nHost: [::1]\r\n\r\n',
      'GET / HTTP/1.1\r\nHost: [::1]:8080\r\n\r\n',
      'GET / HTTP/1.1\r\nHost: [2001:db8::1]:443\r\n\r\n',
      'GET / HTTP/1.0\r\n\r\n',
      'GET / HTTP/1.0\r\nHost: example.com:80\r\n\r\n',
    ]
    for (const raw of valid) {
      const whole = new Harness(new HttpRequestDecoder())
      const split = new Harness(new HttpRequestDecoder())
      await whole.feed(raw)
      await split.feed(
        ...[...new TextEncoder().encode(raw)].map((byte: number): number[] => [
          byte,
        ]),
      )

      expect<string[]>(whole.errors()).toEqual([])
      expect<string[]>(split.errors()).toEqual([])
      expect<boolean>(whole.recorder.messages[0] instanceof HttpRequest).toBe(
        true,
      )
      expect<boolean>(split.recorder.messages[0] instanceof HttpRequest).toBe(
        true,
      )
    }

    const invalid = [
      'GET / HTTP/1.1\r\nHost:\r\n\r\n',
      'GET / HTTP/1.0\r\nHost:\r\n\r\n',
      'GET / HTTP/1.1\r\nHost: game server\r\n\r\n',
      'GET / HTTP/1.1\r\nHost: game\tserver\r\n\r\n',
      'GET / HTTP/1.1\r\nHost: evil/path\r\n\r\n',
      'GET / HTTP/1.1\r\nHost: user@example.com\r\n\r\n',
      'GET / HTTP/1.1\r\nHost: example.com?a=1\r\n\r\n',
      'GET / HTTP/1.1\r\nHost: example.com#frag\r\n\r\n',
      'GET / HTTP/1.1\r\nHost: example.com:\r\n\r\n',
      'GET / HTTP/1.1\r\nHost: example.com:65536\r\n\r\n',
      'GET / HTTP/1.1\r\nHost: example.com:+80\r\n\r\n',
      'GET / HTTP/1.1\r\nHost: example.com:-1\r\n\r\n',
      'GET / HTTP/1.1\r\nHost: example.com:abc\r\n\r\n',
      'GET / HTTP/1.1\r\nHost: :8080\r\n\r\n',
      'GET / HTTP/1.1\r\nHost: [::1\r\n\r\n',
      'GET / HTTP/1.1\r\nHost: []\r\n\r\n',
      'GET / HTTP/1.1\r\nHost: [not-ipv6]\r\n\r\n',
      'GET / HTTP/1.1\r\nHost: [::1]extra\r\n\r\n',
      'GET / HTTP/1.1\r\nHost: [::1]:70000\r\n\r\n',
      'GET / HTTP/1.1\r\nHost: ::1\r\n\r\n',
      'GET / HTTP/1.0\r\nHost: evil@host\r\n\r\n',
    ]
    for (const raw of invalid) {
      const whole = new Harness(new HttpRequestDecoder())
      const split = new Harness(new HttpRequestDecoder())
      await whole.feed(raw)
      await split.feed(
        ...[...new TextEncoder().encode(raw)].map((byte: number): number[] => [
          byte,
        ]),
      )

      for (const harness of [whole, split]) {
        const failure = harness.recorder.errors[0]
        expect<boolean>(failure instanceof HttpDecoderError).toBe(true)
        expect<HttpResponseStatus | undefined>(
          failure instanceof HttpDecoderError ? failure.status : undefined,
        ).toBe(HttpResponseStatus.BAD_REQUEST)
        expect<string[]>(harness.errors()).toEqual(['Host header is invalid'])
      }
    }
  })
})
