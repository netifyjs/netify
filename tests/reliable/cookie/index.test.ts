import { describe, expect, test } from 'bun:test'

import { CookieJar } from '../../../src/reliable/index.ts'

describe('CookieJar', (): void => {
  test('takes a cookie once from its sender and caps what each host or /64 spends', (): void => {
    const jar = new CookieJar(2)
    const time = CookieJar.now()
    const sender = { hostname: '2001:db8::1', port: 4000 }
    const cookie = jar.issue(sender, 7, time)
    const scratch = new Uint8Array(29)
    jar.issueInto(sender, 7, time, scratch, 13)
    const checks = [
      jar.verify(sender, 7, time, cookie),
      jar.verify({ ...sender, port: 4001 }, 7, time, cookie),
      jar.verify(sender, 8, time, cookie),
      jar.spend(cookie, sender),
      jar.verify(sender, 7, time, cookie),
    ]
    const hosts = [
      '2001:db8:0:0:ffff::2',
      '2001:db8::3',
      '2001:db8:0:1::1',
      '10.0.0.1',
    ]
    const spends = hosts.map((hostname: string, index: number): boolean =>
      jar.spend(new Uint8Array(16).fill(index), { hostname, port: 1 }),
    )

    expect<Uint8Array>(scratch.subarray(13, 29)).toEqual(
      Uint8Array.from(cookie),
    )
    expect<boolean[]>(checks).toEqual([true, false, false, true, false])
    expect<boolean[]>(spends).toEqual([true, false, true, true])
  })
})
