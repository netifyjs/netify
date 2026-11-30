import { describe, expect, test } from 'bun:test'

import {
  HttpHeaders,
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

    expect<() => unknown>(badName).toThrow('Header name is invalid')
    expect<() => unknown>(badValue).toThrow('Header value is invalid')
  })
})
