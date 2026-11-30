import { describe, expect, test } from 'bun:test'

import { Terms } from '../../../src/reliable/index.ts'

describe('Terms', (): void => {
  test('survives a packet and settles on the smaller limits', (): void => {
    const ours = Terms.of([{ delivery: 'reliable-ordered' }], 1024, 1200, 4096)
    const theirs = Terms.of([{ delivery: 'reliable-ordered' }], 64, 1400, 9000)
    const other = Terms.of([{ delivery: 'unreliable' }], 64, 1400, 9000)
    const bytes = new Uint8Array(20)
    theirs.write(bytes, 3)

    const agreed = ours.meet(Terms.read(bytes, 3))

    expect<Terms>(Terms.read(bytes, 3)).toEqual(theirs)
    expect<number[]>([
      agreed.window,
      agreed.mtu,
      agreed.maxMessageSize,
    ]).toEqual([64, 1200, 4096])
    expect<boolean[]>([ours.matches(theirs), ours.matches(other)]).toEqual([
      true,
      false,
    ])
    expect<string | null>(Terms.read(new Uint8Array(12), 0).refusal()).toBe(
      'Window is out of range',
    )
  })
})
