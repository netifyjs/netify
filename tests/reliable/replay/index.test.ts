import { describe, expect, test } from 'bun:test'

import { ReplayWindow } from '../../../src/reliable/index.ts'

describe('ReplayWindow', (): void => {
  test('forgets old numbers as the window moves on', (): void => {
    const window = new ReplayWindow(64)
    for (const number of [0, 3, 60]) window.add(number)

    const early = [0, 1, 3, 60, 61].map((number: number): boolean =>
      window.refuses(number),
    )
    window.add(66)
    const moved = [1, 2, 3, 64, 66, 67].map((number: number): boolean =>
      window.refuses(number),
    )
    window.add(1000)

    expect<boolean[]>(early).toEqual([true, false, true, true, false])
    expect<boolean[]>(moved).toEqual([true, true, true, false, true, false])
    expect<boolean[]>([
      window.refuses(936),
      window.refuses(940),
      window.contains(936),
      window.contains(1000),
    ]).toEqual([true, false, false, true])
  })
})
