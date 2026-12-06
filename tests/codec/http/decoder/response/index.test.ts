import { describe, expect, test } from 'bun:test'

import {
  HttpContent,
  HttpResponse,
  HttpResponseDecoder,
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
})
