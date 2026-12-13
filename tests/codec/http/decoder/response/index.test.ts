import { describe, expect, test } from 'bun:test'

import {
  HttpContent,
  HttpDecoderError,
  HttpResponse,
  HttpResponseDecoder,
  HttpResponseStatus,
  LastHttpContent,
} from '../../../../../src/codec/http/index.ts'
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

describe('HttpResponseDecoder', (): void => {
  test('skips the body of a 204', async (): Promise<void> => {
    const harness = new Harness(new HttpResponseDecoder())

    await harness.feed(
      'HTTP/1.1 204 No Content\r\nContent-Length: 5\r\n\r\nHTTP/1.1 404 Not Found\r\nContent-Length: 4\r\n\r\nnope',
    )

    const responses = harness.recorder.messages.filter(
      (message: unknown): message is HttpResponse =>
        message instanceof HttpResponse,
    )
    expect<number[]>(
      responses.map((response: HttpResponse): number => response.status.code),
    ).toEqual([204, 404])
    expect<string | undefined>(responses[1]?.status.reasonPhrase).toBe(
      'Not Found',
    )
    expect<string>(bodyOf(harness)).toBe('nope')
  })

  test('reads a body until the channel closes', async (): Promise<void> => {
    const harness = new Harness(new HttpResponseDecoder())

    await harness.feed('HTTP/1.0 200\r\n\r\nsome ', 'bytes')
    harness.channel.ended()
    await harness.channel.closed

    const response = harness.recorder.messages[0]
    if (!(response instanceof HttpResponse)) throw new Error('Not a response')
    expect<string>(response.status.reasonPhrase).toBe('OK')
    expect<string>(bodyOf(harness)).toBe('some bytes')
    expect<boolean>(
      harness.recorder.messages.at(-1) instanceof LastHttpContent,
    ).toBe(true)
  })

  test('stops decoding after switching protocols', async (): Promise<void> => {
    const harness = new Harness(new HttpResponseDecoder())

    await harness.feed(
      'HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\r\n',
      [0x81, 0x00],
    )

    expect<number>(harness.recorder.messages.length).toBe(2)
    expect<string[]>(harness.errors()).toEqual([])
  })

  test('decodes dribbled responses byte by byte and rejects oversized headers promptly', async (): Promise<void> => {
    const raw = new TextEncoder().encode(
      'HTTP/1.1 200 OK\r\nX-First: one\r\nX-Fold: a\r\n b\r\nContent-Length: 5\r\n\r\nhello',
    )
    const dribbled = new Harness(new HttpResponseDecoder())

    await dribbled.feed(...[...raw].map((byte: number): number[] => [byte]))

    const response = dribbled.recorder.messages[0]
    if (!(response instanceof HttpResponse)) throw new Error('Not a response')
    expect<number>(response.status.code).toBe(200)
    expect<string | null>(response.headers.get('x-first')).toBe('one')
    expect<string | null>(response.headers.get('x-fold')).toBe('a b')
    expect<string>(bodyOf(dribbled)).toBe('hello')
    expect<string[]>(dribbled.errors()).toEqual([])

    const oversizedDribbled = new Harness(
      new HttpResponseDecoder({
        /**
         * Small header cap
         */
        maxHeaderSize: 32,
      }),
    )
    const bigHead = new TextEncoder().encode(
      'HTTP/1.1 200 OK\r\nX-A: 0123456789\r\nX-B: 01234567890123456789\r\n\r\n',
    )

    await oversizedDribbled.feed(
      ...[...bigHead].map((byte: number): number[] => [byte]),
    )

    const dribbledError = oversizedDribbled.recorder.errors[0]
    if (!(dribbledError instanceof HttpDecoderError)) {
      throw new Error('Not an HTTP decoder error')
    }

    expect<string[]>(oversizedDribbled.errors()).toEqual([
      'Header is too large',
    ])
    expect<HttpResponseStatus>(dribbledError.status).toBe(
      HttpResponseStatus.REQUEST_HEADER_FIELDS_TOO_LARGE,
    )

    const bounded = new Harness(
      new HttpResponseDecoder({
        /**
         * Small header cap
         */
        maxHeaderSize: 64,
      }),
    )
    const payload = 'a'.repeat(1024 * 1024)

    await bounded.feed('HTTP/1.1 200 OK\r\n', `X-Big: ${payload}`)

    const boundedError = bounded.recorder.errors[0]
    if (!(boundedError instanceof HttpDecoderError)) {
      throw new Error('Not an HTTP decoder error')
    }

    expect<string[]>(bounded.errors()).toEqual(['Header is too large'])
    expect<HttpResponseStatus>(boundedError.status).toBe(
      HttpResponseStatus.REQUEST_HEADER_FIELDS_TOO_LARGE,
    )
  })
})
