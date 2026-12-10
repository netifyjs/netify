import { describe, expect, test } from 'bun:test'

import {
  HttpHeaders,
  HttpMethod,
  HttpRequest,
  HttpResponseStatus,
  type HeaderEntry,
} from '../../../../src/codec/http/index.ts'

describe('HttpHeaders', (): void => {
  test('matches names without regard to case', (): void => {
    const headers = new HttpHeaders([['Connection', 'keep-alive, Upgrade']])

    headers.add('Set-Cookie', 'a=1').add('Host', 'x').add('set-cookie', 'b=2')
    const cookies = headers.getAll('SET-COOKIE')
    const upgrade = headers.hasToken('connection', 'upgrade')
    headers.set('host', ['y', 'z']).remove('CONNECTION')

    expect<string[]>(cookies).toEqual(['a=1', 'b=2'])
    expect<HeaderEntry[]>(headers.entries()).toEqual([
      ['Set-Cookie', 'a=1'],
      ['set-cookie', 'b=2'],
      ['host', 'y'],
      ['host', 'z'],
    ])
    expect<boolean>(upgrade).toBe(true)
  })

  test('refuses header injection', (): void => {
    const headers = new HttpHeaders()

    const badName = (): unknown => headers.add('Bad Name', 'x')
    const badValue = (): unknown => headers.add('X', 'a\r\nInjected: 1')
    const badControl = (): unknown => headers.add('X', 'a\x07b')
    const badDel = (): unknown => headers.add('X', 'a\x7fb')
    const badPhrase = (): HttpResponseStatus =>
      new HttpResponseStatus(200, 'OK\x07')
    const conflicting = new HttpRequest(HttpMethod.POST, '/')
    conflicting.headers.add('Content-Length', '5').add('Content-Length', '6')
    const matching = new HttpRequest(HttpMethod.POST, '/')
    matching.headers.add('Content-Length', ' 5 ').add('Content-Length', '\t5')
    const exoticSpace = new HttpRequest(HttpMethod.POST, '/')
    exoticSpace.headers.add('Content-Length', '\u00a05')

    expect<() => unknown>(badName).toThrow('Header name is invalid')
    expect<() => unknown>(badValue).toThrow('Header value is invalid')
    expect<() => unknown>(badControl).toThrow('Header value is invalid')
    expect<() => unknown>(badDel).toThrow('Header value is invalid')
    expect<() => HttpResponseStatus>(badPhrase).toThrow(
      'Reason phrase is invalid',
    )
    expect<number | null>(conflicting.contentLength()).toBeNull()
    expect<number | null>(matching.contentLength()).toBe(5)
    expect<number | null>(exoticSpace.contentLength()).toBeNull()
  })

  test('tracks exact wire size across single, repeated and non-ASCII replacements', (): void => {
    const headers = new HttpHeaders([
      ['Content-Type', 'text/plain'],
      ['X-Tag', 'one'],
      ['X-Tag', 'two'],
    ])
    expect<number>(headers.measureWire()).toBe(headers.serialize().length)

    headers.set('Content-Type', 'application/json')
    expect<number>(headers.measureWire()).toBe(headers.serialize().length)

    headers.set('X-Tag', 'solo')
    expect<number>(headers.measureWire()).toBe(headers.serialize().length)

    headers.set('X-Tag', 'caf\u00e9')
    expect<number>(headers.measureWire()).toBe(-1)

    headers.set('X-Tag', 'plain')
    expect<number>(headers.measureWire()).toBe(headers.serialize().length)
    expect<string | null | undefined>(headers.getOnly('x-tag')).toBe('plain')
    headers.add('X-Tag', 'extra')
    expect<string | null | undefined>(headers.getOnly('x-tag')).toBeUndefined()
  })
})
