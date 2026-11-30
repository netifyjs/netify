import { describe, expect, test } from 'bun:test'

import { Lane } from '../../../src/reliable/index.ts'

describe('Lane', (): void => {
  test('caps what an unordered lane holds for unfinished messages', (): void => {
    const lane = new Lane(
      { delivery: 'reliable-unordered' },
      { window: 8, maxMessageSize: 250, maxHeldBytes: 1000 },
    )
    const piece = new Uint8Array(100).fill(1)
    const delivered: Uint8Array[] = []
    const deliver = (content: Uint8Array): void => {
      delivered.push(content)
    }

    const kept = [
      lane.receive(2, 1, 2, piece, deliver),
      lane.receive(2, 1, 2, piece, deliver),
      lane.receive(1, 0, 2, piece, deliver),
      lane.receive(1, 0, 2, piece, deliver),
    ]
    const refused = [
      lane.receive(8, 0, 2, piece, deliver),
      lane.receive(4, 0, 3, piece, deliver),
      lane.receive(5, 1, 3, piece, deliver),
      lane.receive(6, 2, 3, piece, deliver),
      lane.receive(6, 2, 4, piece, deliver),
    ]

    expect<boolean[]>(kept).toEqual([true, true, true, true])
    expect<boolean[]>(refused).toEqual([false, true, true, false, false])
    expect<number[]>(
      delivered.map((content: Uint8Array): number => content.length),
    ).toEqual([200])
  })
})
